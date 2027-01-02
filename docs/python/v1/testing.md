# Testing code that uses Limitful

Every Limitful utility takes a `clock=`; time-dependent behavior is driven by
that clock, not by the wall clock ([D-103](../../decisions.md#d-103-the-clock-is-public-api),
[PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in)). The rules from
the project's [testing guide](../../testing.md#deterministic-time) apply to
your tests too: no `sleep`, assert at boundaries, gate jobs instead of racing
them, and assert the observed peak.

`limitful.testing` is public API:

| Helper | What it does |
| --- | --- |
| `ManualClock(start=0.0)` | A `Clock` whose `now()` moves only when you call `await clock.advance(seconds)` |
| `await clock.advance(seconds)` | First settles (so tasks created just before have armed their timers), then steps time to each due deadline up to the target in deadline order, settling after each step; a timer armed during a wake-up fires in the same call if it falls inside the window. Finally `now()` is the target and the loop settles once more |
| `clock.pending_timers` | How many sleepers are armed and not yet woken; assert `0` to check that nothing left a timer behind |
| `settle()` | `await settle()` runs every ready task and callback until the loop is idle, without moving time; it cannot wait for real I/O |
| `EventRecorder()` | A listener that records events; `recorder.of_type(JobRejected)` filters them |
| `FakeRedisAdapter(clock=...)` | In-memory Redis for the Lua scripts, with `fail()`, `stall()`, and `recover()` to induce outages; `stored_keys()` lists what it holds |

The exact definitions are in [PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in).

## Setup

pytest-asyncio runs each test in a fresh event loop. Create controllers inside
the test or a fixture, never at module level, so each one binds to that test's
loop.

```toml
# pyproject.toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
```

```python
from collections.abc import AsyncGenerator

import pytest_asyncio

from limitful import RateController
from limitful.testing import ManualClock


@pytest_asyncio.fixture
async def clock() -> ManualClock:
    return ManualClock()


@pytest_asyncio.fixture
async def controller(clock: ManualClock) -> AsyncGenerator[RateController, None]:
    async with RateController(2, max_queued=2, queue_wait_timeout=5.0, clock=clock) as limited:
        yield limited
```

## Test your own code, not the library

Write code that receives its controller (constructor injection), then pass a
small, clocked controller from the test.

```python
import asyncio

import pytest

from limitful import QueueFullError, RateController
from limitful.testing import ManualClock, settle


class ReportService:
    def __init__(self, controller: RateController) -> None:
        self.build = controller.wrap(self._build)

    async def _build(self, report_id: str) -> str:
        await asyncio.sleep(0)
        return f"report:{report_id}"


async def test_service_rejects_when_saturated() -> None:
    gate = asyncio.Event()

    async def blocking(report_id: str) -> str:
        await gate.wait()
        return report_id

    async with RateController(1, max_queued=1, clock=ManualClock()) as controller:
        service = ReportService(controller)
        assert await service.build("r-1") == "report:r-1"

        hold = controller.wrap(blocking)
        running = asyncio.create_task(hold("a"))
        queued = asyncio.create_task(hold("b"))
        try:
            await settle()
            with pytest.raises(QueueFullError):
                await service.build("r-2")
        finally:
            gate.set()  # a failed assertion must not leave drain waiting forever
        assert [await running, await queued] == ["a", "b"]
```

## Assert ceilings by their peak

```python
import asyncio

from limitful import RateController
from limitful.testing import settle


async def test_never_more_than_three_in_flight() -> None:  # RC-001
    gate = asyncio.Event()
    running = peak = 0

    async def job() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await gate.wait()
        running -= 1

    async with RateController(3, max_queued=100) as controller:
        tasks = [asyncio.create_task(controller.run(job)) for _ in range(20)]
        try:
            await settle()
            assert peak == 3 and controller.snapshot().queued == 17
        finally:
            gate.set()  # release even when the assertion fails, or drain hangs
        await asyncio.gather(*tasks)
    assert peak == 3
```

Count entries into **your** function, as above, rather than trusting a counter
inside the library.

## Assert timeouts at the boundary

```python
import asyncio

import pytest

from limitful import RateController, TimedOutError
from limitful.testing import ManualClock, settle


async def test_execution_timeout_cancels_the_job_at_exactly_ten_seconds() -> None:
    clock = ManualClock()
    cancelled = asyncio.Event()

    async def slow() -> None:
        try:
            await clock.sleep_until(clock.now() + 3600)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async with RateController(1, max_queued=1, execution_timeout=10.0, clock=clock) as controller:
        call = asyncio.create_task(controller.run(slow))
        await settle()
        await clock.advance(9.999)
        assert not call.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await call
        assert info.value.stage == "execution" and cancelled.is_set()
```

Give each stage its own value in tests that involve more than one, so an
off-by-one-stage bug cannot pass.

## Assert what caller cancellation does

Cancelling a caller cancels its running job. The caller is released at once; the
job holds its slot until it has really ended ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
The matrix row `QA-021` still words the older rule, under which the work
completed; D-248 is newer and this is what Python does.

```python
import asyncio

import pytest

from limitful import JobFinished, RateController
from limitful.testing import EventRecorder, settle


async def test_caller_cancellation_cancels_started_work() -> None:  # QA-021 (as amended by D-248)
    answer = asyncio.Event()  # what the job is waiting for
    cleanup_done = asyncio.Event()
    seen: list[str] = []
    events = EventRecorder()

    async def capture() -> str:
        try:
            await answer.wait()
        except asyncio.CancelledError:
            seen.append("cancelled")
            await cleanup_done.wait()  # a slow unwind: a rollback, a closing socket
            raise
        return "captured"

    async with RateController(1, max_queued=1) as controller:
        with controller.subscribe(events):
            caller = asyncio.create_task(controller.run(capture))
            try:
                await settle()
                caller.cancel()
                await settle()
                assert caller.done()  # released at once, before the job has unwound
                with pytest.raises(asyncio.CancelledError):
                    await caller
                assert seen == ["cancelled"]  # the job's own task was cancelled
                assert controller.snapshot().in_flight == 1  # the slot is still held
            finally:
                answer.set()  # a job that was never cancelled can still finish
                cleanup_done.set()  # a cancelled job can finish unwinding
            await controller.aclose()  # drain while still subscribed, so JobFinished is seen
    assert [e.outcome for e in events.of_type(JobFinished)] == ["cancelled"]
```

## Record events

```python
import asyncio

import pytest

from limitful import JobRejected, QueueFullError, RateController
from limitful.testing import EventRecorder, settle


async def test_rejections_are_announced() -> None:
    events = EventRecorder()
    gate = asyncio.Event()

    async with RateController(1, max_queued=1) as controller:
        with controller.subscribe(events):
            held = [asyncio.create_task(controller.run(gate.wait)) for _ in range(2)]
            try:
                await settle()
                with pytest.raises(QueueFullError):
                    await controller.run(gate.wait)
            finally:
                gate.set()
            await asyncio.gather(*held)

    assert [event.reason for event in events.of_type(JobRejected)] == ["queue-full"]
```

## Code that also sleeps on its own

`ManualClock` drives Limitful's timers. If the code under test also calls
`asyncio.sleep`, the `looptime` plugin fakes the whole loop's time; Limitful's
default clock follows the loop, so both move together.

```python
import asyncio

import pytest

from limitful import RateController


async def poll_until_ready(controller: RateController, attempts: int) -> int:
    for attempt in range(1, attempts + 1):
        if await controller.run(asyncio.sleep, 30, attempt == 3):
            return attempt
    return -1


@pytest.mark.looptime
async def test_polling_takes_ninety_virtual_seconds() -> None:
    loop = asyncio.get_running_loop()
    start = loop.time()
    async with RateController(1, max_queued=1) as controller:
        assert await poll_until_ready(controller, attempts=5) == 3
    assert loop.time() - start == pytest.approx(90)
```

Do not use freezegun or time-machine for this: neither moves `loop.time()`.

## Contributors: case IDs

Tests in the Limitful repository carry the shared case ID in a comment above
the test (`# RC-001`, `# QA-021`) so a change to the
[test matrix](../../testing.md#test-matrix) finds every binding's test. Python
does not run the `PW-*` cases ([D-260](../../decisions.md#d-260-python-v1-does-not-ship-parallelworkers),
[PY-017](./decisions.md#py-017-is-parallelworkers-exposed)).
