"""This process's place among its peers: heartbeats, the live count and Redis health.

Health goes `healthy -> degraded` with the first failed call of anyone, and back
only through one heartbeat in which every participant reconciles its state
(`recovering`). While not healthy the known count is frozen (D-084): it may rise,
which shrinks a share, and never falls.

It stays so for one more `heartbeat_every` after recovery. An outage longer than
`stale_after` makes every member look dead, and the first instance back removes
them all; only after an interval has each live peer had its turn to rejoin.
"""

import asyncio
from collections.abc import Callable
from typing import Literal, Protocol, cast

from .._events import (
    EventHub,
    PeerEvicted,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from .._options import context_without_job
from .._time import Clock
from ._backend import Backend, reason_for
from ._scripts import HEARTBEAT, LEAVE, members_key

Health = Literal["healthy", "degraded", "recovering"]


class Participant(Protocol):
    """A synchronizer that uses this membership."""

    def health_changed(self) -> None:
        """Redis was lost or found again."""
        ...

    async def maintain(self) -> None:
        """Bring Redis in line with what this process holds; raise if it fails."""
        ...


def _text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode()
    if not isinstance(value, str):
        raise TypeError(f"unexpected reply from the heartbeat script: {value!r:.40}")
    return value


def _parse(reply: object) -> tuple[int, int, list[str]]:
    if isinstance(reply, list):
        items = cast("list[object]", reply)
        match items[:2]:
            case [int(count), int(rank)] if count > rank >= 0:
                return count, rank, [_text(member) for member in items[2:]]
            case _:
                pass
    raise ValueError(f"unexpected reply from the heartbeat script: {reply!r:.80}")


class Membership:
    """The heartbeat loop of one healthcheck and what it has learned."""

    def __init__(
        self,
        *,
        backend: Backend,
        key_prefix: str,
        instance_id: str,
        heartbeat_every: float,
        stale_after: float,
        clock: Clock,
        source: str,
        hub: EventHub,
    ) -> None:
        self.key_prefix = key_prefix
        self.instance_id = instance_id
        # Also how long a claim lives without being extended.
        self.lease_ms = max(1, round(stale_after * 1000))
        self.clock = clock
        self._backend = backend
        self._every = heartbeat_every
        self._source = source
        self._hub = hub
        self._keys = (members_key(key_prefix),)
        self._health: Health = "healthy"
        # Rises with every change of health, so that a late failure is told apart.
        self.generation = 0
        # (live instances, this one's rank by id): the ones in force, and the newest.
        self._count: int | None = None
        self._rank = 0
        self._latest = (1, 0)
        self._degraded_since = 0.0
        # After a recovery the count may not fall before a heartbeat made then.
        self._held_until: float | None = None
        self._participants: list[Participant] = []
        self._task: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()
        self._halted = asyncio.Event()

    @property
    def health(self) -> Health:
        # Once halted nobody keeps this instance alive in Redis.
        return "degraded" if self._halted.is_set() else self._health

    @property
    def is_ready(self) -> bool:
        """Whether the first heartbeat has been answered or given up on."""
        return self._ready.is_set()

    def view(self) -> tuple[int | None, int]:
        """The live count and rank in force; the count is `None` if never learned."""
        return self._count, self._rank

    def join(self, participant: Participant) -> Callable[[], None]:
        """Take part until the returned function is called."""
        self._participants.append(participant)

        def leave() -> None:
            if participant in self._participants:
                self._participants.remove(participant)

        return leave

    def start(self) -> None:
        """Begin to heartbeat, once."""
        if self._task is None and not self._halted.is_set():
            self._task = asyncio.get_running_loop().create_task(
                self._run(), context=context_without_job()
            )

    async def ready(self) -> None:
        """Start, and return once the first heartbeat is answered or given up on."""
        self.start()
        await self._ready.wait()

    def lost(self, error: Exception, generation: int) -> None:
        """A call made while health was in `generation` failed."""
        if generation != self.generation or self._health == "degraded":
            return
        was = self._health
        if was == "healthy":
            self._degraded_since = self.clock.now()
        self._change("degraded")
        if was == "healthy" and self._hub.has_listeners:
            self._hub.emit(
                SynchronizationDegraded(
                    self._source,
                    self.clock.now(),
                    scope="*",
                    reason=reason_for(error),
                    live_instances=self._count or 1,
                )
            )

    def halt(self) -> None:
        """Stop heartbeating after the one in flight."""
        self._halted.set()
        self._ready.set()
        self._notify()

    async def leave(self) -> None:
        """Remove this instance, once the last heartbeat can no longer add it back."""
        if self._task is None:
            return
        await asyncio.wait((self._task,))
        try:
            await self._backend.run(LEAVE, self._keys, [self.instance_id])
        except Exception as error:
            self.lost(error, self.generation)

    async def _run(self) -> None:
        while not self._halted.is_set():
            started = self.clock.now()
            try:
                await self._beat()
            except Exception as error:
                # The loop outlives any failure: without it this instance goes stale.
                asyncio.get_running_loop().call_exception_handler(
                    {"message": "a Redis heartbeat failed", "exception": error}
                )
            finally:
                self._ready.set()
            await self._pause(started + self._every)

    async def _pause(self, until: float) -> None:
        loop = asyncio.get_running_loop()
        timer = loop.create_task(self.clock.sleep_until(until))
        halted = loop.create_task(self._halted.wait())
        try:
            await asyncio.wait((timer, halted), return_when=asyncio.FIRST_COMPLETED)
        finally:
            timer.cancel()
            halted.cancel()

    async def _beat(self) -> None:
        generation = self.generation
        started = self.clock.now()
        try:
            reply = await self._backend.run(
                HEARTBEAT, self._keys, [self.instance_id, self.lease_ms]
            )
            count, rank, dead = _parse(reply)
        except Exception as error:
            self.lost(error, generation)
            return
        self._observe(count, rank, started)
        self._announce_evicted(dead)
        if self._halted.is_set():
            return
        if self._health == "healthy":
            await self._maintain()
        else:
            await self._recover(started)

    def _observe(self, count: int, rank: int, beat: float) -> None:
        self._latest = (count, rank)
        held = self._held_until
        if self._health == "healthy" and (held is None or beat >= held):
            self._held_until = None
            self._count, self._rank = count, rank
            if held is not None:
                self._notify()
        elif self._count is not None:
            # Frozen: a newcomer may shrink the share, a removal never enlarges it.
            self._count = max(self._count, count)

    def _announce_evicted(self, dead: list[str]) -> None:
        for instance_id in dead:
            if self._hub.has_listeners:
                self._hub.emit(
                    PeerEvicted(self._source, self.clock.now(), instance_id, self._latest[0])
                )

    async def _maintain(self) -> None:
        generation = self.generation
        try:
            await self._synchronize()
        except Exception as error:
            self.lost(error, generation)

    async def _recover(self, started: float) -> None:
        self._change("recovering")
        generation = self.generation
        try:
            await self._synchronize()
        except Exception:
            # Still the same outage, which has been announced already.
            if generation == self.generation:
                self._change("degraded")
            return
        if generation != self.generation:
            return
        # Redis is reconciled; the count still waits for the peers (see above).
        if self._count is None:
            self._count, self._rank = self._latest
        self._held_until = started + self._every
        self._change("healthy")
        if self._hub.has_listeners:
            self._hub.emit(
                SynchronizationRecovered(
                    self._source, self.clock.now(), self.clock.now() - self._degraded_since
                )
            )
        # What was granted locally while the reconciliation ran.
        await self._maintain()

    async def _synchronize(self) -> None:
        results = await asyncio.gather(
            *(participant.maintain() for participant in self._participants),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, BaseException):
                raise result

    def _change(self, health: Health) -> None:
        self._health = health
        self.generation += 1
        self._notify()

    def _notify(self) -> None:
        for participant in list(self._participants):
            participant.health_changed()
