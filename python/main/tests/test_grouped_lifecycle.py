"""Shutdown reaches every group at once."""

import asyncio

import pytest
from _core_helpers import clean_loop, finished  # noqa: F401
from _grouped_helpers import GroupBench, opened, submit

from limitful import (
    ControllerClosedError,
    Group,
    GroupedRateController,
    JobCancelledError,
    JobRejected,
    LimitfulEvent,
    StateChanged,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle

GROUPS = {name: Group(concurrency=1, max_queued=5) for name in ("a", "b", "c")}


def _grouped(clock: ManualClock | None = None, grace: float | None = None) -> GroupedRateController:
    return GroupedRateController(
        groups=GROUPS, global_concurrency=2, clock=clock, graceful_shutdown_period=grace
    )


def _kinds(results: list[str | BaseException]) -> list[str]:
    return [
        r if isinstance(r, str) else f"{type(r).__name__}:{getattr(r, 'stage', '')}"
        for r in results
    ]


# GRC-011, LC-001, LC-005: a drain runs what every group has queued, then closes.
async def test_drain_runs_the_queued_jobs_of_every_group(clock: ManualClock) -> None:
    bench = GroupBench()
    limits = _grouped(clock)
    calls = submit(limits, bench, "a1", "a2", "b1", "b2", "c1", "c2")
    await settle()
    closing = asyncio.create_task(limits.aclose())
    for _ in range(6):
        await settle()
        assert not closing.done()
        assert bench.running <= 2
        bench.release(next(n for n in bench.started if n not in bench.ended))
    await closing
    assert list(await asyncio.gather(*calls)) == ["a1", "a2", "b1", "b2", "c1", "c2"]
    assert limits.snapshot().in_flight == 0
    assert clock.pending_timers == 0


# GRC-011, LC-002, LC-003 (as amended by D-248), LC-005: cancel-pending fails every group's
# queued jobs and cancels the running ones; a slot freed on the way starts nothing.
async def test_cancel_pending_cancels_every_group() -> None:
    bench = GroupBench()
    limits = _grouped()
    calls = submit(limits, bench, "a1", "b1", "a2", "b2", "c1")
    await settle()
    await limits.aclose(mode="cancel-pending")
    results = await asyncio.gather(*calls, return_exceptions=True)

    assert _kinds(results) == [
        "JobCancelledError:executing",
        "JobCancelledError:executing",
        "JobCancelledError:queued",
        "JobCancelledError:queued",
        "JobCancelledError:queued",
    ]
    assert bench.started == ["a1", "b1"]
    assert sorted(bench.cancelled) == ["a1", "b1"]
    totals = [group.totals.cancelled for group in limits.snapshot().groups.values()]
    assert totals == [2, 2, 1]


# LC-006 (as amended by D-248): a drain cancels nothing.
async def test_a_drain_cancels_no_running_job() -> None:
    bench = GroupBench()
    limits = _grouped()
    calls = submit(limits, bench, "a1", "b1")
    await settle()
    closing = asyncio.create_task(limits.aclose())
    await settle()
    assert bench.cancelled == []
    bench.release_all()
    await closing
    assert list(await asyncio.gather(*calls)) == ["a1", "b1"]


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_the_grace_period_covers_every_group(clock: ManualClock, mode: str) -> None:
    bench = GroupBench()
    limits = _grouped(clock, grace=5)
    calls = submit(limits, bench, "a1", "b1", "c1", "a2")
    await settle()
    closing = asyncio.create_task(limits.aclose(mode=mode))  # type: ignore[arg-type]
    await clock.advance(4.999)
    assert bench.cancelled == []
    await clock.advance(0.001)
    await closing
    assert sorted(bench.cancelled) == ["a1", "b1"]
    results = await asyncio.gather(*calls, return_exceptions=True)
    assert _kinds(results)[:2] == ["JobCancelledError:executing"] * 2
    assert _kinds(results)[2:] == ["JobCancelledError:queued"] * 2
    assert clock.pending_timers == 0


# LC-010: cancel-pending during a drain cancels what every group still has queued.
# LC-011: a drain after it restores nothing.
async def test_a_drain_escalates_in_every_group_and_never_back(recorder: EventRecorder) -> None:
    bench = GroupBench()
    limits = _grouped(ManualClock(), grace=100)
    limits.subscribe(recorder)
    calls = submit(limits, bench, "a1", "b1", "a2", "b2", "c1")
    await settle()
    draining = asyncio.create_task(limits.aclose())
    await settle()
    escalating = asyncio.create_task(limits.aclose(mode="cancel-pending"))
    relaxing = asyncio.create_task(limits.aclose())
    await settle()
    assert bench.started == ["a1", "b1"] and bench.cancelled == []  # the period still runs
    assert limits.snapshot().groups["a"].state == "cancelling"
    bench.release_all()
    await asyncio.gather(draining, escalating, relaxing)
    results = await asyncio.gather(*calls, return_exceptions=True)
    assert _kinds(results) == ["a1", "b1"] + ["JobCancelledError:queued"] * 3
    assert [e.current for e in recorder.of_type(StateChanged)] == [
        "draining",
        "cancelling",
        "closed",
    ]


# The state change is announced before anything the shutdown does to a job of any group.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_the_state_change_precedes_what_the_shutdown_causes(mode: str) -> None:
    bench = GroupBench()
    limits = _grouped()
    calls = submit(limits, bench, "a1", "b1", "a2", "b2")
    await settle()
    seen: list[LimitfulEvent] = []
    limits.subscribe(seen.append)
    closing = asyncio.create_task(limits.aclose(mode=mode))  # type: ignore[arg-type]
    await settle()
    bench.release_all()
    await closing
    await asyncio.gather(*calls, return_exceptions=True)
    assert isinstance(seen[0], StateChanged)
    assert seen[0].current == ("draining" if mode == "drain" else "cancelling")
    assert isinstance(seen[-1], StateChanged) and seen[-1].current == "closed"


# LC-004, QA-016: no group takes new work once shutdown has begun, in either mode.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_no_group_accepts_work_after_shutdown_begins(mode: str) -> None:
    bench = GroupBench()
    limits = _grouped()
    calls = submit(limits, bench, "a1")
    await settle()
    closing = asyncio.create_task(limits.aclose(mode=mode))  # type: ignore[arg-type]
    await settle()
    for group in GROUPS:
        with pytest.raises(ControllerClosedError):
            await limits.run(bench.job, f"{group}-late", group=group)
        assert limits.can_start_now(group) is False
    bench.release_all()
    await closing
    await asyncio.gather(*calls, return_exceptions=True)


# A listener can submit to another group while shutdown is still closing them one by one.
async def test_a_listener_cannot_slip_work_into_a_group_not_yet_closed() -> None:
    bench = GroupBench()
    groups = {
        "a": Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=1)),
        "b": Group(concurrency=1),
    }
    limits = GroupedRateController(groups=groups)
    attempts: list[ControllerClosedError | None] = []

    def on_event(event: LimitfulEvent) -> None:
        if not isinstance(event, JobRejected) or event.group != "a" or attempts:
            return
        coroutine = limits.run(bench.job, "b-late", group="b")
        try:
            coroutine.send(None)  # run the submission here, inside the listener
        except ControllerClosedError as refused:
            attempts.append(refused)
        else:  # accepted into "b": the bug this test is for
            attempts.append(None)
            coroutine.close()

    limits.subscribe(on_event)
    calls = submit(limits, bench, "a1", "a2", "a3")
    await settle()
    closing = asyncio.create_task(limits.aclose())
    await settle()
    bench.release_all()
    await closing
    await asyncio.gather(*calls, return_exceptions=True)

    assert isinstance(attempts[0], ControllerClosedError)
    assert "b-late" not in bench.started
    assert limits.snapshot().groups["b"].totals.accepted == 0


async def test_callers_waiting_for_room_in_any_group_are_turned_away_at_shutdown() -> None:
    bench = GroupBench()
    waiting = Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=2))
    limits = GroupedRateController(groups={"a": waiting, "b": waiting})
    calls = submit(limits, bench, "a1", "a2", "a3", "b1", "b2", "b3")
    await settle()
    closing = asyncio.create_task(limits.aclose())
    await settle()
    assert [g.waiting_for_queue for g in limits.snapshot().groups.values()] == [0, 0]
    bench.release_all()
    await closing
    results = await asyncio.gather(*calls, return_exceptions=True)
    assert [type(r).__name__ for r in results].count("ControllerClosedError") == 2


# Shutdown waits for the work itself, not only for its callers.
async def test_aclose_waits_for_cancelled_work_of_every_group_to_end(
    recorder: EventRecorder,
) -> None:
    bench = GroupBench()
    limits = _grouped()
    limits.subscribe(recorder)
    calls = [
        asyncio.create_task(limits.run(bench.stubborn, name, group=name[0]))
        for name in ("a1", "b1")
    ]
    await settle()
    closing = asyncio.create_task(limits.aclose(mode="cancel-pending"))
    results = await asyncio.gather(*calls, return_exceptions=True)
    assert all(isinstance(r, JobCancelledError) for r in results)
    bench.release("a1")
    await settle()
    assert not closing.done()
    assert limits.snapshot().in_flight == 1
    bench.release("b1")
    await closing
    assert len(finished(recorder.events)) == 2


async def test_leaving_the_block_drains_every_group() -> None:
    bench = GroupBench()
    async with opened(bench, _grouped()) as limits:
        calls = submit(limits, bench, "a1", "b1", "c1")
        await settle()
        bench.release_all()
    assert list(await asyncio.gather(*calls)) == ["a1", "b1", "c1"]
    assert limits.snapshot().groups["a"].state == "closed"


async def test_a_controller_is_tied_to_its_loop() -> None:
    limits = _grouped()

    async def work() -> None:
        return None

    await limits.run(work, group="a")

    def elsewhere() -> None:
        with pytest.raises(RuntimeError, match="another event loop"):
            asyncio.run(limits.run(work, group="a"))

    await asyncio.to_thread(elsewhere)
    await limits.aclose()
