"""Closing a bridge as the process ends: why `atexit` is too late, and what works."""

import pytest
from test_sync_bridge_process import run_script

# The application both children run. Its two jobs are still waiting when the drain
# starts, and then need the loop's default executor, as real jobs do: one through
# `to_thread`, one through a host name lookup.
APPLICATION = """
import asyncio
import atexit
from contextlib import asynccontextmanager
from functools import partial

from limitful import RateController
from limitful.sync import LoopThread


@asynccontextmanager
async def lifespan():
    draining = asyncio.Event()
    async with RateController(2, max_queued=10) as jobs:
        try:
            yield jobs, draining
        finally:
            draining.set()  # leaving the controller then drains what waited for this


async def in_a_thread(draining):
    await draining.wait()
    return await asyncio.to_thread(len, "abc")


async def look_up(draining):
    await draining.wait()
    await asyncio.get_running_loop().getaddrinfo("localhost", 80)
    return "resolved"


def report(name, future):
    print(name, future.exception() or future.result(), sep=": ", flush=True)


def submit_both(bridge, *, warm=True):
    if warm:  # the application has done work in a thread before, as most have
        bridge.call(asyncio.to_thread, len, "")
    jobs, draining = bridge.resources
    for fn in (in_a_thread, look_up):
        bridge.submit(jobs.run, fn, draining).add_done_callback(partial(report, fn.__name__))
"""


def outcomes(main: str) -> list[str]:
    done = run_script(APPLICATION + main)
    assert (done.returncode, done.stderr) == (0, "")
    return sorted(done.stdout.splitlines())


# Proves the claim in sync.md: `atexit` callbacks run after Python has shut its
# executors down, so a drain started there fails every job that needs a thread.
# This is Python's own order; if a version changes it, the page can be reread.
@pytest.mark.parametrize(
    ("warm", "refused"),
    [
        (True, "cannot schedule new futures after"),
        # With no thread pool used before, Python cannot even make one by then.
        (False, "can't register atexit after shutdown"),
    ],
    ids=["pool-used-before", "no-pool-yet"],
)
def test_jobs_that_need_a_thread_fail_in_a_drain_started_by_atexit(
    warm: bool, refused: str
) -> None:
    main = f"""
bridge = LoopThread(lifespan)
atexit.register(bridge.close)
submit_both(bridge, warm={warm})
"""
    lines = outcomes(main)

    assert [line.split(":")[0] for line in lines] == ["in_a_thread", "look_up"]
    assert all(refused in line for line in lines), lines


# Proves what the page recommends instead: the same jobs succeed when the drain
# starts while the program is still running.
@pytest.mark.parametrize(
    "main",
    [
        """
with LoopThread(lifespan) as bridge:
    submit_both(bridge)
""",
        """
bridge = LoopThread(lifespan)
try:
    submit_both(bridge)
finally:
    bridge.close()  # what a framework's shutdown hook does
""",
    ],
    ids=["with-block", "explicit-close"],
)
def test_the_same_jobs_succeed_when_the_bridge_is_closed_before_exit(main: str) -> None:
    assert outcomes(main) == ["in_a_thread: 3", "look_up: resolved"]
