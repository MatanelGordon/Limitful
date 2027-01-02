"""`limitful.retry` inside and outside a rate or throughput controller (D-261, INV-6).

The grouped pair of these is in `test_grouped_composition.py`.
"""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop  # noqa: F401

import limitful
from limitful import (
    Err,
    JobCancelledError,
    JobFinished,
    QueueFullError,
    RateController,
    SlidingWindow,
    TaskFailedError,
    ThroughputController,
    TimedOutError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle


class Flaky:
    """Fails its first `failures` calls, then returns "done"."""

    def __init__(self, failures: int = 1) -> None:
        self.attempts = 0
        self._failures = failures

    async def __call__(self) -> str:
        self.attempts += 1
        if self.attempts <= self._failures:
            raise ConnectionError(f"attempt {self.attempts}")
        return "done"


# D-261: the retrying function is one job, so it keeps the only slot through the backoff.
async def test_an_inner_retry_holds_the_slot_through_backoff(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    flaky, bench = Flaky(), Bench()
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)

    async with RateController(1, clock=clock) as rate:
        rate.subscribe(recorder)
        first = asyncio.create_task(rate.run(retrying))
        await settle()
        other = asyncio.create_task(rate.run(bench.job, "other"))
        await clock.advance(9)
        assert (flaky.attempts, bench.started) == (1, [])
        assert (rate.snapshot().in_flight, rate.snapshot().queued) == (1, 1)
        await clock.advance(1)
        assert await first == "done"
        assert bench.started == ["other"]
        bench.release("other")
        await other
    assert len(recorder.of_type(JobFinished)) == 2


# D-261: to a throughput controller the retrying function is one start, whatever it repeats.
async def test_an_inner_retry_spends_one_credit(clock: ManualClock) -> None:
    flaky = Flaky(failures=2)
    retrying = limitful.retry(attempts=3, delay=1, clock=clock)(flaky)
    async with ThroughputController(2, 100, strategy=SlidingWindow(), clock=clock) as starts:
        job = asyncio.create_task(starts.run(retrying))
        await settle()
        await clock.advance(1)
        await clock.advance(1)
        assert await job == "done"
        assert flaky.attempts == 3
        assert starts.snapshot().available_credits == 1


# RD-012, RD-013, INV-6: with the retry outside, backoff holds no slot and the next attempt
# waits in the queue like any new job.
async def test_an_outer_retry_releases_the_slot_and_queues_again(clock: ManualClock) -> None:
    flaky, bench = Flaky(), Bench()
    async with RateController(1, clock=clock) as rate:
        retrying = limitful.retry(attempts=2, delay=10, clock=clock)(rate.wrap(flaky))
        first = asyncio.create_task(retrying())
        await settle()
        assert rate.snapshot().in_flight == 0
        other = asyncio.create_task(rate.run(bench.job, "other"))
        await settle()
        assert bench.started == ["other"]
        await clock.advance(10)
        assert (flaky.attempts, rate.snapshot().queued) == (1, 1)
        bench.release("other")
        assert await first == "done"
        await other


# D-015, INV-6: each outer attempt is a new start, so it waits for its own credit.
async def test_an_outer_retry_pays_a_credit_per_attempt(clock: ManualClock) -> None:
    flaky = Flaky()
    async with ThroughputController(1, 10, strategy=SlidingWindow(), clock=clock) as starts:
        retrying = limitful.retry(attempts=2, delay=1, clock=clock)(starts.wrap(flaky))
        job = asyncio.create_task(retrying())
        await settle()
        await clock.advance(1)
        assert (flaky.attempts, starts.snapshot().queued) == (1, 1)
        await clock.advance(8)
        assert flaky.attempts == 1
        await clock.advance(1)
        assert await job == "done"


# RD-007, INV-5: cancelling the caller during an inner backoff ends the job and frees the slot.
async def test_cancel_during_an_inner_backoff(clock: ManualClock, recorder: EventRecorder) -> None:
    flaky, bench = Flaky(), Bench()
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)
    async with RateController(1, clock=clock) as rate:
        rate.subscribe(recorder)
        first = asyncio.create_task(rate.run(retrying))
        await settle()
        other = asyncio.create_task(rate.run(bench.job, "other"))
        await settle()
        first.cancel()
        await settle()
        assert first.cancelled()
        assert bench.started == ["other"]
        assert clock.pending_timers == 0
        bench.release("other")
        await other
        await clock.advance(10)
        assert flaky.attempts == 1
    assert [e.outcome for e in recorder.of_type(JobFinished)] == ["cancelled", "succeeded"]


# RD-007: cancelled in an outer backoff, nothing is left in the controller and none follows.
async def test_cancel_during_an_outer_backoff(clock: ManualClock) -> None:
    flaky = Flaky()
    async with RateController(1, clock=clock) as rate:
        retrying = limitful.retry(attempts=2, delay=10, clock=clock)(rate.wrap(flaky))
        job = asyncio.create_task(retrying())
        await settle()
        job.cancel()
        await settle()
        assert job.cancelled()
        assert clock.pending_timers == 0
        assert (rate.snapshot().in_flight, rate.snapshot().queued) == (0, 0)
        await clock.advance(10)
        assert flaky.attempts == 1


# QA-009, INV-7: cancelled while its second attempt is queued, that attempt never runs.
async def test_cancel_while_an_outer_retry_is_queued_again(clock: ManualClock) -> None:
    flaky, bench = Flaky(), Bench()
    async with RateController(1, clock=clock) as rate:
        retrying = limitful.retry(attempts=2, delay=10, clock=clock)(rate.wrap(flaky))
        job = asyncio.create_task(retrying())
        await settle()
        other = asyncio.create_task(rate.run(bench.job, "other"))
        await clock.advance(10)
        assert rate.snapshot().queued == 1
        job.cancel()
        await settle()
        assert job.cancelled()
        assert rate.snapshot().queued == 0
        bench.release("other")
        await other
        assert flaky.attempts == 1


# D-250, ER-003: the controller's refusal is not retried, and stays a refusal under capture.
async def test_an_outer_retry_passes_a_full_queue_through(clock: ManualClock) -> None:
    flaky, bench = Flaky(failures=0), Bench()
    async with RateController(1, max_queued=1, clock=clock) as rate:
        held = [asyncio.create_task(rate.run(bench.job, name)) for name in "ab"]
        await settle()
        retrying = limitful.retry(attempts=3, delay=10, clock=clock)(rate.wrap(flaky))
        outcome = await capture(retrying())
        assert isinstance(outcome, Err)
        assert isinstance(outcome.error, QueueFullError)
        assert (flaky.attempts, clock.pending_timers) == (0, 0)
        bench.release_all()
        await asyncio.gather(*held)


# QA-014, ER-004: the execution timeout covers the whole retrying job, backoff included.
async def test_an_execution_timeout_ends_an_inner_backoff(clock: ManualClock) -> None:
    flaky = Flaky()
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)
    async with RateController(1, execution_timeout=5, clock=clock) as rate:
        job = asyncio.create_task(rate.run(retrying))
        await settle()
        await clock.advance(4)
        assert not job.done()
        await clock.advance(1)
        with pytest.raises(TimedOutError) as failed:
            await job
        assert failed.value.stage == "execution"
        assert (rate.snapshot().in_flight, clock.pending_timers) == (0, 0)
        await clock.advance(10)
        assert flaky.attempts == 1


# D-250: a shutdown cancellation is terminal for an outer retry.
async def test_an_outer_retry_does_not_retry_a_shutdown_cancellation(clock: ManualClock) -> None:
    bench = Bench()
    rate = RateController(1, clock=clock)
    retrying = limitful.retry(attempts=3, delay=10, clock=clock)(rate.wrap(bench.job))
    job = asyncio.create_task(retrying("a"))
    await settle()
    await rate.aclose(mode="cancel-pending")
    with pytest.raises(JobCancelledError):
        await job
    assert (bench.started, clock.pending_timers) == (["a"], 0)


# ER-004, ER-005: retry exhausted inside a job is that job's failure.
async def test_an_exhausted_inner_retry_is_a_task_failure(clock: ManualClock) -> None:
    flaky = Flaky(failures=5)
    retrying = limitful.retry(attempts=2, delay=1, clock=clock)(flaky)
    async with RateController(1, clock=clock) as rate:
        job = asyncio.create_task(capture(rate.run(retrying)))
        await settle()
        await clock.advance(1)
        outcome = await job
    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert isinstance(outcome.error.cause, limitful.RetryExhaustedError)
