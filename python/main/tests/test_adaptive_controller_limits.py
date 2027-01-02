"""How a `RateController` enforces what its policy proposes: the gate, events and shutdown."""

import asyncio
import dataclasses
from collections.abc import Callable
from typing import Any

import pytest
from _adaptive_controller_helpers import (
    RefusedError,
    Script,
    backing_off,
    changes,
    classify,
    failing_classifier,
    refuse,
)
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401

from limitful import (
    AdaptivePolicyFailed,
    AdaptiveSample,
    DefaultOverclockPolicy,
    EffectiveLimitChanged,
    JobFinished,
    JobStarted,
    Keep,
    LimitfulEvent,
    Nominal,
    QueueFullError,
    RateController,
    SetCapacity,
    StateChanged,
    adaptive_policy,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _preset(
    safety: Callable[[], float | None] | None = None, *, max_duration: float = 5.0
) -> DefaultOverclockPolicy:
    return DefaultOverclockPolicy(
        nominal=1,
        enter_after=2.0,
        exit_after=1.0,
        max_duration=max_duration,
        cooldown=10.0,
        safety=safety,
    )


def _backlog(controller: RateController, bench: Bench, count: int) -> "list[asyncio.Task[str]]":
    return [spawn(controller.run(bench.job, str(n))) for n in range(count)]


# AC-011: a proposed capacity above the configured envelope is clamped.
# AC-012: adaptation can never raise in-flight work above the controller's number.
async def test_a_proposal_outside_the_envelope_is_clamped(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(4, adaptive=script.policy(nominal=2), clock=clock) as controller:
        script.answers = [SetCapacity(1_000, "huge"), SetCapacity(-7, "tiny")]
        tasks = _backlog(controller, bench, 12)
        await clock.advance(1.0)
        assert controller.snapshot().effective_concurrency == 4
        assert controller.snapshot().in_flight == 4
        assert bench.peak == 4

        await clock.advance(1.0)
        assert controller.snapshot().effective_concurrency == 1
        bench.release_all()
        await asyncio.gather(*tasks)
    assert bench.peak == 4


async def test_an_increase_starts_waiting_jobs_after_the_change_is_announced(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    log: list[tuple[str, int, int]] = []
    async with RateController(3, adaptive=script.policy(nominal=1), clock=clock) as controller:

        def watch(event: LimitfulEvent) -> None:
            snapshot = controller.snapshot()
            log.append((type(event).__name__, snapshot.effective_concurrency, snapshot.in_flight))

        script.answers = [SetCapacity(3, "probe-up")]
        tasks = _backlog(controller, bench, 3)
        await settle()
        with controller.subscribe(watch):
            await clock.advance(1.0)
        # Written to the gate, announced, and only then dispatched.
        assert log == [
            ("EffectiveLimitChanged", 3, 1),
            ("JobStarted", 3, 2),
            ("JobStarted", 3, 3),
        ]
        bench.release_all()
        await asyncio.gather(*tasks)


async def test_a_reduction_lets_running_jobs_finish_and_admits_none_until_below(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    async with RateController(3, adaptive=script.policy(), clock=clock) as controller:
        script.answers = [SetCapacity(1, "back-off")]
        tasks = _backlog(controller, bench, 5)
        await clock.advance(1.0)
        assert (controller.snapshot().effective_concurrency, bench.running) == (1, 3)
        assert bench.cancelled == []
        assert not controller.can_start_now()

        bench.release("0", "1")
        await settle()
        assert bench.started == ["0", "1", "2"]  # one running, which is the new limit
        bench.release("2")
        await settle()
        assert bench.started == ["0", "1", "2", "3"]
        bench.release_all()
        assert await asyncio.gather(*tasks) == ["0", "1", "2", "3", "4"]


async def test_a_change_event_carries_the_documented_fields(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()
    async with RateController(
        8, adaptive=script.policy(nominal=5), clock=clock, name="search"
    ) as controller:
        with controller.subscribe(events):
            script.answers = [SetCapacity(2, "partner-quota")]
            held = _backlog(controller, bench, 1)
            await clock.advance(1.0)
            bench.release_all()
            await asyncio.gather(*held)
    [change] = events.of_type(EffectiveLimitChanged)
    assert change == EffectiveLimitChanged("search", 1.0, 5, 5, 2, "partner-quota")


# AC-010: a throwing policy falls back to the nominal limit and never retains an overclock.
async def test_a_raising_policy_ends_the_overclock_and_says_so_in_order(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()
    boom = RuntimeError("policy bug")
    async with RateController(4, adaptive=script.policy(nominal=2), clock=clock) as controller:
        with controller.subscribe(events):
            script.answers = [SetCapacity(4, "up"), boom]
            tasks = _backlog(controller, bench, 8)
            await clock.advance(1.0)
            assert controller.snapshot().effective_concurrency == 4
            await clock.advance(1.0)
            assert controller.snapshot().effective_concurrency == 2
            assert controller.snapshot().in_flight == 4  # nothing was cancelled
            bench.release_all()
            await asyncio.gather(*tasks)  # no job was failed by the policy
    [failed] = events.of_type(AdaptivePolicyFailed)
    assert (failed.error, failed.effective) == (boom, 2)
    found = events.events
    assert found.index(failed) + 1 == found.index(events.of_type(EffectiveLimitChanged)[1])
    assert changes(events) == [(2, 4, "up"), (4, 2, "policy-failed")]


# AC-010: a throwing classifier falls back to nominal, before the freed slot is filled again.
async def test_a_raising_classifier_ends_the_overclock_before_the_next_start(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()

    async def fails_when_released() -> str:
        await bench.job("fails")
        return await refuse("throttled")

    async with RateController(
        3, adaptive=script.policy(nominal=1), classify=failing_classifier, clock=clock
    ) as controller:
        script.answers = [SetCapacity(3, "up")]
        held = spawn(controller.run(bench.job, "held"))
        await clock.advance(1.0)
        failing = asyncio.create_task(controller.run(fails_when_released))
        others = [spawn(controller.run(bench.job, name)) for name in ("other", "next")]
        await settle()
        with controller.subscribe(events):
            bench.release("fails")
            await settle()
        assert controller.snapshot().effective_concurrency == 1
        assert bench.started == ["held", "fails", "other"]
        assert [type(e) for e in events.events] == [
            AdaptivePolicyFailed,
            EffectiveLimitChanged,
            JobFinished,
        ]
        assert changes(events) == [(3, 1, "classifier-failed")]
        bench.release_all()
        await asyncio.gather(held, *others)
        with pytest.raises(Exception, match="throttled"):
            await failing


# AC-015: an overclock expires under virtual time even if no new signal arrives.
async def test_an_overclock_expires_with_no_completion_at_all(clock: ManualClock) -> None:
    events = EventRecorder()
    bench = Bench()
    async with RateController(3, adaptive=_preset(), clock=clock) as controller:
        with controller.subscribe(events):
            tasks = _backlog(controller, bench, 6)
            await clock.advance(2.999)
            assert controller.snapshot().effective_concurrency == 1
            await clock.advance(0.001)
            assert controller.snapshot().effective_concurrency == 3
            await clock.advance(4.999)
            assert controller.snapshot().effective_concurrency == 3
            await clock.advance(0.001)  # the last sample that fits in five seconds
            assert controller.snapshot().effective_concurrency == 1
            assert (bench.running, bench.ended) == (3, [])
            bench.release_all()
            await asyncio.gather(*tasks)
    assert changes(events) == [(1, 3, "sustained-demand"), (3, 1, "max-duration")]


# AC-016: a stale or invalid signal returns capacity to nominal immediately.
@pytest.mark.parametrize("reading", [None, float("nan"), float("inf"), 2.0, "high", "raises"])
async def test_a_bad_safety_signal_ends_the_overclock(clock: ManualClock, reading: Any) -> None:
    signal: list[Any] = [0.0]
    events = EventRecorder()
    bench = Bench()

    def safety() -> float | None:
        if signal[0] == "raises":
            raise OSError("metrics backend down")
        value: float | None = signal[0]
        return value

    async with RateController(
        3, adaptive=_preset(safety, max_duration=60.0), clock=clock
    ) as controller:
        with controller.subscribe(events):
            tasks = _backlog(controller, bench, 6)
            await clock.advance(3.0)
            assert controller.snapshot().effective_concurrency == 3
            signal[0] = reading
            await clock.advance(1.0)
            assert controller.snapshot().effective_concurrency == 1
            bench.release_all()
            await asyncio.gather(*tasks)
    assert len(events.of_type(AdaptivePolicyFailed)) == 1
    assert changes(events)[-1] == (3, 1, "policy-failed")


# AC-017: unused adaptive headroom never accumulates as a later burst.
async def test_an_idle_controller_comes_back_at_nominal(clock: ManualClock) -> None:
    events = EventRecorder()
    bench = Bench()
    async with RateController(3, adaptive=_preset(max_duration=600.0), clock=clock) as controller:
        with controller.subscribe(events):
            tasks = _backlog(controller, bench, 4)
            await clock.advance(3.0)
            assert controller.snapshot().effective_concurrency == 3
            bench.release_all()
            await asyncio.gather(*tasks)
            await clock.advance(1.0)  # found idle at this tick
            assert controller.snapshot().effective_concurrency == 1
            assert clock.pending_timers == 0

            await clock.advance(1_000.0)
            later = Bench()
            burst = _backlog(controller, later, 10)
            await settle()
            assert (later.running, controller.snapshot().effective_concurrency) == (1, 1)
            later.release_all()
            await asyncio.gather(*burst)
    assert changes(events) == [(1, 3, "sustained-demand"), (3, 1, "idle")]


# AC-013: a ceiling above the nominal value does not by itself enable an overclock.
async def test_room_above_nominal_is_not_used_unless_the_policy_asks(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(8, adaptive=script.policy(nominal=2), clock=clock) as controller:
        tasks = _backlog(controller, bench, 20)
        await clock.advance(30.0)
        assert (controller.snapshot().effective_concurrency, bench.peak) == (2, 2)
        bench.release_all()
        await asyncio.gather(*tasks)


# AC-022: one immutable normalized context per evaluation, and a reason in what follows.
async def test_the_sample_describes_the_controller(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(
        8, adaptive=script.policy(nominal=4, every=2.0), clock=clock
    ) as controller:
        tasks = _backlog(controller, bench, 2)
        await clock.advance(2.0)
        more = _backlog(controller, bench, 5)
        await clock.advance(2.0)
        bench.release_all()
        await asyncio.gather(*tasks, *more)
    first, second = script.samples
    assert first == AdaptiveSample(4, 4, 1, 8, 0.5, 0, {}, 2.0)
    assert (second.utilization, second.queued, second.at) == (1.0, 3, 4.0)
    with pytest.raises(dataclasses.FrozenInstanceError):
        first.queued = 3  # type: ignore[misc]  # frozen
    with pytest.raises(TypeError):
        first.outcomes["success"] = 1  # type: ignore[index]  # read only


async def test_use_above_a_reduced_limit_reads_as_full(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(4, adaptive=script.policy(), clock=clock) as controller:
        script.answers = [SetCapacity(1, "down")]
        tasks = _backlog(controller, bench, 4)
        await clock.advance(2.0)
        assert script.samples[1].utilization == 1.0
        bench.release_all()
        await asyncio.gather(*tasks)


# AC-023: evaluation runs outside any critical section; the policy may read the controller.
async def test_the_policy_and_classifier_may_read_the_controller(clock: ManualClock) -> None:
    seen: list[tuple[str, int, bool]] = []
    bench = Bench()

    def look(where: str) -> None:
        controller.estimated_start_at()
        snapshot = controller.snapshot()
        seen.append((where, snapshot.in_flight, controller.can_start_now()))

    class Looking(Script):
        def __call__(self, state: None, sample: AdaptiveSample) -> Any:
            look("policy")
            return super().__call__(state, sample)

    def means(error: Exception) -> Any:
        look("classify")
        return "ignore"

    controller = RateController(2, adaptive=Looking().policy(), classify=means, clock=clock)
    async with controller:
        held = spawn(controller.run(bench.job, "held"))
        with pytest.raises(Exception, match="ignore"):
            await controller.run(refuse, "ignore")
        await clock.advance(1.0)
        bench.release_all()
        await held
    assert seen == [("classify", 1, True), ("policy", 1, True)]


# AC-024: submitting jobs does not evaluate the policy; only the interval does.
async def test_submissions_and_completions_never_evaluate(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(2, adaptive=script.policy(every=5.0), clock=clock) as controller:
        bench.release_all()
        held = asyncio.create_task(controller.run(asyncio.Event().wait))
        await asyncio.gather(*(controller.run(bench.job, str(n)) for n in range(100)))
        await clock.advance(4.999)
        assert script.samples == []
        await clock.advance(0.001)
        assert len(script.samples) == 1
        held.cancel()
        with pytest.raises(asyncio.CancelledError):
            await held


# AC-025: shutdown ends an active overclock at once and no later answer raises capacity.
async def test_a_drain_lowers_to_nominal_first_and_never_raises_again(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()
    controller = RateController(4, adaptive=script.policy(nominal=2), clock=clock)
    script.answers = [SetCapacity(4, "up"), SetCapacity(4, "up-again"), SetCapacity(1, "down")]
    tasks = _backlog(controller, bench, 10)
    await clock.advance(1.0)
    with controller.subscribe(events):
        closing = asyncio.create_task(controller.aclose())
        await settle()
        assert [type(e) for e in events.events] == [StateChanged, EffectiveLimitChanged]
        assert changes(events) == [(4, 2, "shutdown")]

        await clock.advance(1.0)  # a drain is still sampled, but cannot go up
        assert controller.snapshot().effective_concurrency == 2
        bench.release("0", "1", "2")
        await settle()
        assert controller.snapshot().in_flight == 2  # queued jobs run at nominal
        await clock.advance(1.0)  # it can still go down
        assert controller.snapshot().effective_concurrency == 1
        bench.release_all()
        await asyncio.gather(*tasks)
        await closing
    assert clock.pending_timers == 0
    assert len(events.of_type(JobStarted)) == 6


# AC-025: cancel-pending ends the overclock too.
async def test_cancel_pending_ends_the_overclock(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()
    controller = RateController(
        4, adaptive=script.policy(nominal=2), graceful_shutdown_period=30.0, clock=clock
    )
    script.answers = [SetCapacity(4, "up"), SetCapacity(4, "up-again")]
    tasks = _backlog(controller, bench, 6)
    await clock.advance(1.0)
    with controller.subscribe(events):
        closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
        await clock.advance(1.0)
        assert controller.snapshot().effective_concurrency == 2
        bench.release_all()
        await asyncio.gather(*tasks, return_exceptions=True)
        await closing
    assert changes(events) == [(4, 2, "shutdown")]
    assert clock.pending_timers == 0


# AC-026: adaptation changes only the effective bound (rate controller: no other limit moves).
async def test_the_queue_bound_holds_while_the_limit_moves(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(
        3, max_queued=2, adaptive=script.policy(nominal=1), clock=clock
    ) as controller:
        script.answers = [SetCapacity(3, "up")]
        tasks = _backlog(controller, bench, 3)
        await clock.advance(1.0)
        tasks += _backlog(controller, bench, 2)
        await settle()
        with pytest.raises(QueueFullError):
            await controller.run(bench.job, "over")
        seen = controller.snapshot()
        assert (seen.concurrency, seen.max_queued, seen.effective_concurrency) == (3, 2, 3)
        bench.release_all()
        await asyncio.gather(*tasks)


# AC-018 (accepted changes and failures only: v1 emits nothing for a refusal that
# changes nothing, as the Python page says).
async def test_every_accepted_change_is_announced_with_its_reason(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()
    async with RateController(6, adaptive=script.policy(nominal=3), clock=clock) as controller:
        with controller.subscribe(events):
            script.answers = [
                SetCapacity(5, "one"),
                Keep("nothing"),
                SetCapacity(5, "same"),
                SetCapacity(2, "two"),
                Nominal("three"),
                Nominal("already-there"),
            ]
            tasks = _backlog(controller, bench, 1)
            await clock.advance(6.0)
            bench.release_all()
            await asyncio.gather(*tasks)
    assert changes(events) == [(3, 5, "one"), (5, 2, "two"), (2, 3, "three")]


async def test_a_listener_of_a_change_may_submit(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    extra: list[asyncio.Task[str]] = []
    async with RateController(2, adaptive=script.policy(nominal=1), clock=clock) as controller:

        def submit(event: LimitfulEvent) -> None:
            if isinstance(event, EffectiveLimitChanged) and not extra:
                extra.append(spawn(controller.run(bench.job, "from-listener")))

        script.answers = [SetCapacity(2, "up")]
        tasks = _backlog(controller, bench, 1)
        with controller.subscribe(submit):
            await clock.advance(1.0)
        assert bench.started == ["0", "from-listener"]
        bench.release_all()
        await asyncio.gather(*tasks, *extra)


async def test_repeated_pressure_never_takes_the_limit_below_one(clock: ManualClock) -> None:
    bench = Bench()

    async def pressure() -> None:
        with pytest.raises(RefusedError):
            await controller.run(refuse, "throttled")

    async with RateController(
        4, adaptive=backing_off(), classify=classify, clock=clock
    ) as controller:
        held = spawn(controller.run(bench.job, "held"))
        for expected in (2, 1):
            await pressure()
            await clock.advance(1.0)
            assert controller.snapshot().effective_concurrency == expected
        bench.release("held")
        await held
        await pressure()
        last = spawn(controller.run(bench.job, "last"))
        await clock.advance(1.0)
        assert controller.snapshot().effective_concurrency == 1
        bench.release("last")
        await last


# AC-025: from the first word of a shutdown, its listeners see a controller that takes no work.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_a_listener_of_the_shutdown_change_cannot_still_submit(
    clock: ManualClock, mode: Any
) -> None:
    script, bench = Script(), Bench()
    seen: list[tuple[str, int, bool]] = []
    controller = RateController(4, adaptive=script.policy(nominal=2), clock=clock)

    def look(event: LimitfulEvent) -> None:
        if isinstance(event, EffectiveLimitChanged):
            snapshot = controller.snapshot()
            seen.append(
                (snapshot.state, snapshot.effective_concurrency, controller.can_start_now())
            )

    script.answers = [SetCapacity(4, "up")]
    tasks = _backlog(controller, bench, 1)
    await clock.advance(1.0)
    with controller.subscribe(look):
        closing = asyncio.create_task(controller.aclose(mode=mode))
        await settle()
        bench.release_all()
        await closing
        await asyncio.gather(*tasks, return_exceptions=True)
    assert seen == [("draining" if mode == "drain" else "cancelling", 2, False)]


# AC-023: a policy that submits to its own controller does not deadlock or overshoot.
# AC-024: nor does that submission evaluate it again.
@pytest.mark.parametrize("eager", [False, True])
async def test_a_policy_that_submits(clock: ManualClock, eager: bool) -> None:
    _use_task_factory(eager)
    bench = Bench()
    extra: list[asyncio.Task[str]] = []
    evaluations: list[float] = []

    def submits(state: None, sample: AdaptiveSample) -> tuple[None, SetCapacity]:
        evaluations.append(sample.at)
        extra.append(spawn(controller.run(bench.job, f"extra-{len(evaluations)}")))
        return None, SetCapacity(2, "up")

    policy = adaptive_policy(submits, initial=None, nominal=1)
    async with RateController(2, adaptive=policy, clock=clock) as controller:
        tasks = _backlog(controller, bench, 1)
        await clock.advance(1.0)
        assert evaluations == [1.0]
        assert (bench.running, controller.snapshot().effective_concurrency) == (2, 2)
        bench.release_all()
        await asyncio.gather(*tasks, *extra)
    assert bench.peak == 2
    assert clock.pending_timers == 0


# AC-023: a policy that closes its own controller.
# AC-025: and the capacity it proposes in the same answer is not applied.
@pytest.mark.parametrize("eager", [False, True])
async def test_a_policy_that_closes_the_controller(clock: ManualClock, eager: bool) -> None:
    _use_task_factory(eager)
    bench = Bench()
    events = EventRecorder()
    closing: list[asyncio.Task[None]] = []

    def closes(state: None, sample: AdaptiveSample) -> tuple[None, SetCapacity]:
        if not closing:
            closing.append(asyncio.create_task(controller.aclose()))
        return None, SetCapacity(4, "up")

    policy = adaptive_policy(closes, initial=None, nominal=1)
    controller = RateController(4, adaptive=policy, clock=clock)
    with controller.subscribe(events):
        tasks = _backlog(controller, bench, 3)
        await clock.advance(1.0)
        await clock.advance(1.0)
        assert controller.snapshot().effective_concurrency == 1
        bench.release_all()
        await asyncio.gather(*tasks, *closing)
    assert controller.snapshot().state == "closed"
    assert clock.pending_timers == 0
    # Closed inside the evaluation, the answer is never applied. A close task that
    # only runs later finds it applied, and takes it back.
    assert changes(events) == ([] if eager else [(1, 4, "up"), (4, 1, "shutdown")])


# AC-023: a policy that raises on every sample fails no job and keeps being sampled.
async def test_a_policy_that_always_raises(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    script.answers = [RuntimeError("one"), RuntimeError("two")]
    events = EventRecorder()
    async with RateController(2, adaptive=script.policy(), clock=clock) as controller:
        with controller.subscribe(events):
            tasks = _backlog(controller, bench, 3)
            await clock.advance(2.0)
            bench.release_all()
            assert await asyncio.gather(*tasks) == ["0", "1", "2"]
    assert [str(e.error) for e in events.of_type(AdaptivePolicyFailed)] == ["one", "two"]
    assert changes(events) == []


def _use_task_factory(eager: bool) -> None:
    """Run new tasks inside `create_task` when `eager`, so re-entry happens for real."""
    if not eager:
        return
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("eager tasks need Python 3.12")
    asyncio.get_running_loop().set_task_factory(factory)
