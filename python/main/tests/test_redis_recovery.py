"""After an outage or lost data, an instance must not take slots its peers have not re-recorded.

A peer's leases may have run out while it was cut off, so Redis counts less than
what runs. Each instance has its own link to one server, so they come back one by
one.
"""

import pytest
from _redis_helpers import PREFIX, Cluster, Instance, entries

from limitful.testing import FakeRedisAdapter, ManualClock

CLAIMS = f"{PREFIX}:claims:s"


def running(*instances: Instance) -> int:
    return sum(len(one.held) for one in instances)


def healthy(one: Instance) -> bool:
    return one.sync.snapshot().state == "healthy"


def world(every: float = 5.0, stale: float = 20.0) -> tuple[Cluster, ManualClock]:
    clock = ManualClock()
    server = FakeRedisAdapter(clock=clock)
    return Cluster(server, clock, every=every, stale=stale), clock


@pytest.mark.parametrize("phase", [0.2, 0.5, 0.8])
@pytest.mark.parametrize(
    ("every", "stale", "seconds"),
    [
        (5.0, 20.0, 10),
        (5.0, 20.0, 16),
        (5.0, 20.0, 30),
        (10.0, 45.0, 31),
        (10.0, 45.0, 36),
        (10.0, 45.0, 55),
    ],
)
async def test_the_first_instance_back_does_not_take_the_other_s_slots(
    every: float, stale: float, seconds: int, phase: float
) -> None:
    cluster, clock = world(every, stale)
    holder = await cluster.join("h")
    await clock.advance(every * phase)
    other = await cluster.join("o")
    await clock.advance(every * (1 - phase))
    await cluster.beat()
    assert await holder.fill(10) == 10
    await clock.advance(every - 0.01)
    holder.link.down()
    other.link.down()
    await clock.advance(seconds)
    holder.link.up()
    other.link.up()

    worst = running(holder, other)
    for _ in range(int(every * 3 / 0.25)):
        await clock.advance(0.25)
        if healthy(other):
            await other.fill(10)
        worst = max(worst, running(holder, other))

    assert healthy(holder) and healthy(other)
    assert worst == 10
    await cluster.close()


async def test_recovery_adds_nothing_to_what_the_outage_allowed() -> None:
    cluster, clock = world()
    instances = [await cluster.join(f"i{number:02}") for number in range(12)]
    await cluster.beat()
    assert await instances[0].fill(12) == 12
    for one in instances:
        one.link.down()
    await cluster.beat()
    for one in instances:
        await one.fill(12)
    during = running(*instances)

    await clock.advance(25.0)
    instances[5].link.up()
    await cluster.beat()
    await instances[5].fill(12)
    for one in instances:
        one.link.up()
    await clock.advance(10.0)
    for one in instances:
        await one.fill(12)

    assert all(healthy(one) for one in instances)
    assert running(*instances) == during
    await cluster.close()


@pytest.mark.parametrize("seconds", [5, 8, 10, 12, 15, 20, 25, 40])
async def test_running_never_grows_past_the_limit_across_a_recovery(seconds: int) -> None:
    cluster, clock = world()
    a = await cluster.join("a")
    await clock.advance(2.5)
    b = await cluster.join("b")
    await clock.advance(5.0)
    assert await a.claim(10)
    assert await b.fill(10) == 9
    await clock.advance(4.9)
    for one in (a, b):
        one.link.down()
    await clock.advance(seconds)
    for one in (a, b):
        one.link.up()

    worst = running(a, b)
    for _ in range(40):
        await clock.advance(0.5)
        for one in (a, b):
            if healthy(one):
                await one.fill(10)
        worst = max(worst, running(a, b))

    assert worst == 10
    assert len(entries(cluster.server, CLAIMS)) == 10
    await cluster.close()


async def long_outage(cluster: Cluster, a: Instance, b: Instance) -> None:
    """Both lose Redis for longer than a lease; `a` comes back just before its beat."""
    for one in (a, b):
        one.link.down()
    await cluster.clock.advance(cluster.stale * 2 - 0.1)
    a.link.up()
    await cluster.clock.advance(0.1)
    assert healthy(a) and not healthy(b)


async def pair(cluster: Cluster) -> tuple[Instance, Instance]:
    a, b = await cluster.join("a"), await cluster.join("b")
    await cluster.beat()
    return a, b


async def test_a_busy_instance_replaces_its_finished_jobs_while_it_waits_for_peers() -> None:
    cluster, _ = world()
    a, b = await pair(cluster)
    assert await a.fill(3) == 3
    await long_outage(cluster, a, b)

    await a.scope.release(a.held.pop())

    assert await a.fill(10) == 1
    await cluster.close()


async def test_the_wait_ends_and_the_limit_is_used_again() -> None:
    cluster, clock = world()
    a, b = await pair(cluster)
    await long_outage(cluster, a, b)
    assert await a.fill(10) == 0

    await cluster.beat()
    await clock.advance(1.0)

    assert await a.fill(10) == 10
    await cluster.close()


async def test_the_wait_caps_each_group_by_itself() -> None:
    cluster, _ = world()
    a, b = await pair(cluster)
    assert await a.claim(2, group="x", global_limit=10)
    await long_outage(cluster, a, b)

    await a.scope.release(a.held.pop())

    assert not await a.claim(2, group="y", global_limit=10)
    assert await a.claim(2, group="x", global_limit=10)
    await cluster.close()


async def test_after_a_short_loss_an_instance_may_use_its_share_at_once() -> None:
    cluster, _ = world()
    a, b = await pair(cluster)
    a.link.down()
    await cluster.beat()
    a.link.up()
    await cluster.beat()

    # No lease can have run out, so only the local share limits the first beat.
    assert healthy(a)
    assert await a.fill(10) == 5
    await cluster.beat()
    await cluster.clock.advance(1.0)
    assert await a.fill(10) == 5
    await cluster.close()


async def test_an_instance_without_peers_does_not_wait() -> None:
    cluster, clock = world()
    a = await cluster.join("a")
    a.link.down()
    await clock.advance(cluster.stale * 2)
    a.link.up()
    await cluster.beat()

    assert healthy(a)
    assert await a.fill(4) == 4
    await cluster.close()
