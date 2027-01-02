"""RateController: the ceiling, isolation, construction and shutdown refusal."""

import asyncio
import inspect
from collections.abc import Callable
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401  (an autouse fixture)

from limitful import (
    ControllerClosedError,
    JobFinished,
    RateController,
    Reject,
    UnboundedWait,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle


# RC-001: with more than N jobs submitted at once, at most N execute concurrently.
async def test_more_jobs_than_the_ceiling_never_exceed_it() -> None:
    bench = Bench()
    async with RateController(3, max_queued=100) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(20)]
        await settle()
        assert bench.peak == 3
        assert controller.snapshot().in_flight == 3
        assert controller.snapshot().queued == 17
        bench.release_all()
        await asyncio.gather(*tasks)
    assert bench.peak == 3


# RC-002: 1,000 jobs submitted in the same instant all complete, with no per-second cap.
async def test_a_thousand_jobs_submitted_at_once_all_complete(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(4, max_queued=1_000, clock=clock) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(1_000)]
        await settle()
        bench.release_all()
        results = await asyncio.gather(*tasks)
    assert results == [str(n) for n in range(1_000)]
    assert bench.peak == 4
    assert clock.now() == 0.0  # nothing waited for time to pass


# RC-005: completing a job releases its slot and admits the next queued job.
async def test_a_completion_starts_the_next_queued_job() -> None:
    bench = Bench()
    async with RateController(1, max_queued=5) as controller:
        tasks = [spawn(controller.run(bench.job, name)) for name in ("a", "b", "c")]
        await settle()
        assert bench.started == ["a"]
        bench.release("a")
        await settle()
        assert bench.started == ["a", "b"]
        assert await tasks[0] == "a"
        bench.release("b", "c")
        assert await asyncio.gather(*tasks[1:]) == ["b", "c"]


# RC-006: a throwing job surfaces its failure to its own caller only.
async def test_a_failure_reaches_its_own_caller_unchanged() -> None:
    boom = LookupError("no such order")

    async def fail() -> str:
        raise boom

    async def work() -> str:
        return "fine"

    async with RateController(2) as controller:
        failed, worked = await asyncio.gather(
            controller.run(fail), controller.run(work), return_exceptions=True
        )
    assert failed is boom
    assert worked == "fine"


# RC-007: a throwing job does not stop the queue or sibling jobs.
async def test_a_failing_job_does_not_stop_the_queue() -> None:
    async def fail(n: int) -> int:
        if n == 0:
            raise ValueError("bad")
        return n

    async with RateController(1) as controller:
        outcomes = await asyncio.gather(
            *(controller.run(fail, n) for n in range(4)), return_exceptions=True
        )
        assert await controller.run(fail, 9) == 9
    assert isinstance(outcomes[0], ValueError)
    assert outcomes[1:] == [1, 2, 3]


# RC-008: a throwing job raises the error event.
async def test_a_failing_job_is_announced_with_its_error(recorder: EventRecorder) -> None:
    boom = RuntimeError("down")

    async def fail() -> None:
        raise boom

    async with RateController(1) as controller:
        with controller.subscribe(recorder):
            with pytest.raises(RuntimeError):
                await controller.run(fail)
    (event,) = recorder.of_type(JobFinished)
    assert event.outcome == "failed"
    assert event.error is boom
    assert controller.snapshot().totals.failed == 1


# RC-009: no configuration causes a failed job to be re-executed.
async def test_a_failed_job_runs_exactly_once() -> None:
    calls = 0

    async def fail() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError

    async with RateController(2, overflow=Wait(max_waiting=5)) as controller:
        with pytest.raises(ConnectionError):
            await controller.run(fail)
        await settle()
    assert calls == 1
    parameters = inspect.signature(RateController).parameters
    assert not {"retry", "retries", "attempts", "backoff"} & set(parameters)


# RC-010: no minimum spacing is imposed between job starts.
async def test_jobs_start_without_any_time_passing(clock: ManualClock) -> None:
    starts: list[float] = []

    async def stamp() -> None:
        starts.append(clock.now())

    async with RateController(1, clock=clock) as controller:
        await asyncio.gather(*(controller.run(stamp) for _ in range(5)))
    assert starts == [0.0] * 5


# RC-011: a snapshot reports queue depth and in-flight count as observed. Python has no
# worker count (PY-017), so that part of the row does not apply.
async def test_a_snapshot_matches_what_is_observed() -> None:
    bench = Bench()
    async with RateController(2, max_queued=5, name="orders") as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(3)]
        await settle()
        snapshot = controller.snapshot()
        assert (snapshot.name, snapshot.state) == ("orders", "running")
        assert (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue) == (2, 1, 0)
        assert (snapshot.concurrency, snapshot.effective_concurrency) == (2, 2)
        assert snapshot.max_queued == 5
        assert (snapshot.totals.accepted, snapshot.totals.started) == (3, 2)
        status = snapshot.synchronization
        assert (status.mode, status.state) == ("local", "healthy")
        assert (status.live_instances, status.local_share) == (1, 2)
        bench.release_all()
        await asyncio.gather(*tasks)


# RC-012: wrapping a function preserves its input and output contract.
async def test_a_wrapped_function_keeps_its_contract() -> None:
    async def join(left: str, right: str = "b", *, sep: str = "-") -> str:
        """Join two parts."""
        return f"{left}{sep}{right}"

    async with RateController(1) as controller:
        wrapped = controller.wrap(join)
        assert await wrapped("a") == "a-b"
        assert await wrapped("x", "y", sep="+") == "x+y"
        assert await wrapped(left="l", right="r") == "l-r"
    assert wrapped.__name__ == "join"
    assert wrapped.__doc__ == "Join two parts."
    assert inspect.unwrap(wrapped) is join
    assert inspect.iscoroutinefunction(wrapped)
    assert inspect.signature(wrapped) == inspect.signature(join)


# RC-013: concurrency = 1 serializes execution completely.
async def test_a_ceiling_of_one_serializes_in_submission_order() -> None:
    trace: list[str] = []

    async def work(name: str) -> None:
        trace.append(f"start {name}")
        await asyncio.sleep(0)
        trace.append(f"end {name}")

    async with RateController(1) as controller:
        await asyncio.gather(*(controller.run(work, name) for name in "abc"))
    assert trace == [f"{edge} {name}" for name in "abc" for edge in ("start", "end")]


# RC-014: submitting after shutdown begins fails (Python: ControllerClosedError, PY-008).
async def test_submitting_after_shutdown_is_refused() -> None:
    bench = Bench()
    controller = RateController(1)
    running = spawn(controller.run(bench.job, "a"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()
    with pytest.raises(ControllerClosedError):  # while still draining
        await controller.run(bench.job, "late")
    bench.release("a")
    await closing
    assert await running == "a"
    with pytest.raises(ControllerClosedError):  # and once closed
        await controller.wrap(bench.job)("later")
    assert bench.started == ["a"]
    assert controller.snapshot().totals.rejected == 2


# RC-015: invalid configuration fails at construction with an actionable message.
@pytest.mark.parametrize(
    ("build", "error", "message"),
    [
        (lambda: RateController(0), ValueError, "concurrency must be at least 1"),
        (lambda: RateController(-2), ValueError, "concurrency"),
        (lambda: RateController(1.5), TypeError, "concurrency must be an int"),  # type: ignore[arg-type]  # the point of the test
        (lambda: RateController(True), TypeError, "concurrency must be an int"),
        (lambda: RateController(1, max_queued=0), ValueError, "max_queued must be at least 1"),
        (lambda: RateController(1, overflow="wait"), TypeError, "overflow must be"),  # type: ignore[arg-type]  # the point of the test
        (lambda: RateController(1, pre_admission_timeout=0), ValueError, "pre_admission_timeout"),
        (lambda: RateController(1, queue_wait_timeout=-1), ValueError, "queue_wait_timeout"),
        (
            lambda: RateController(1, execution_timeout=float("inf")),
            ValueError,
            "execution_timeout",
        ),
        (
            lambda: RateController(1, graceful_shutdown_period=0),
            ValueError,
            "graceful_shutdown_period",
        ),
        (
            lambda: RateController(1, graceful_shutdown_period=-0.5),
            ValueError,
            "graceful_shutdown_period",
        ),
        (lambda: RateController(1, name=""), ValueError, "name"),
    ],
)
def test_invalid_configuration_is_refused(
    build: Callable[[], Any], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        build()


def test_options_report_what_was_configured(clock: ManualClock) -> None:
    plain = RateController(4).options
    assert (plain.concurrency, plain.max_queued, plain.overflow) == (4, 1024, Reject())
    assert plain.execution_timeout is None
    assert plain.graceful_shutdown_period is None

    tuned = RateController(
        2,
        max_queued=7,
        overflow=UnboundedWait(),
        queue_wait_timeout=3,
        clock=clock,
        name="tuned",
    ).options
    assert (tuned.max_queued, tuned.overflow, tuned.queue_wait_timeout) == (7, UnboundedWait(), 3)
    assert (tuned.clock, tuned.name) == (clock, "tuned")


def test_generated_names_differ() -> None:
    first, second = RateController(1), RateController(1)
    assert first.name.startswith("rate-controller-")
    assert first.name != second.name
