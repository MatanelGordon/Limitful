"""The smallest controller that does what "How a controller uses this" says.

It exists so that the written sequence is run, not only read. It has no queue
bound, timeouts or outage handling.
"""

import asyncio
import itertools
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine
from types import TracebackType
from typing import Any, Self, TypeVar

from limitful import (
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    SynchronizationClaim,
    SynchronizationScope,
)

T = TypeVar("T")

TURNS_AFTER_RELEASE = 3

Job = Callable[[], Awaitable[None]]


async def _nothing() -> None:
    await asyncio.sleep(0)


class Borrower:
    def __init__(
        self,
        scope: SynchronizationScope,
        *,
        name: str = "b",
        limit: int = 1,
        turns: int = TURNS_AFTER_RELEASE,
    ) -> None:
        self._scope = scope
        self._name = name
        self._limit = limit
        self._turns = turns
        self._incarnation = uuid.uuid4().hex
        self._reservations = itertools.count()
        self._queue: deque[tuple[str, Job]] = deque()
        self._more = asyncio.Event()
        self._changed = asyncio.Event()
        self._released = False
        self._closing = False
        self._owned: set[asyncio.Task[Any]] = set()
        self._watcher: asyncio.Task[None] | None = None
        self._pump: asyncio.Task[None] | None = None
        self.ran: list[str] = []

    async def __aenter__(self) -> Self:
        self._watcher = asyncio.create_task(self._watch())
        await asyncio.sleep(0)  # the watcher registers before the first claim
        self._pump = asyncio.create_task(self._claim_loop())
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._closing = True
        assert self._pump is not None and self._watcher is not None
        self._pump.cancel()
        while self._owned:
            await asyncio.wait(self._owned)
        self._watcher.cancel()
        await asyncio.wait((self._pump, self._watcher))

    def submit(self, job_id: str, job: Job = _nothing) -> None:
        self._queue.append((job_id, job))
        self._more.set()

    def withdraw(self, job_id: str) -> None:
        self._queue = deque(entry for entry in self._queue if entry[0] != job_id)

    def _own(self, work: Coroutine[Any, Any, T]) -> "asyncio.Task[T]":
        task = asyncio.create_task(work)
        self._owned.add(task)
        task.add_done_callback(self._owned.discard)
        return task

    async def _watch(self) -> None:
        while True:
            await self._scope.wait_changed()
            self._changed.set()

    async def _claim_loop(self) -> None:
        while True:
            while not self._queue:
                self._more.clear()
                await self._more.wait()
            if self._released:
                self._released = False
                for _ in range(self._turns):
                    await asyncio.sleep(0)
            self._changed.clear()
            claiming = self._own(self._claim_for(self._queue[0]))
            await asyncio.wait((claiming,))  # cancelling this loop leaves the claim running
            if claiming.result():
                await self._changed.wait()

    async def _claim_for(self, head: tuple[str, Job]) -> bool:
        """Claim for the head job and deal with the answer. True means denied."""
        job_id, job = head
        identity = ClaimIdentity(
            scope=self._scope.name,
            instance_incarnation=self._incarnation,
            controller=self._name,
            job_id=job_id,
            reservation=next(self._reservations),
        )
        answer = await self._scope.claim(SynchronizationClaim(identity=identity, limit=self._limit))
        if isinstance(answer, DeniedClaim):
            return True
        if not self._closing and self._queue and self._queue[0] is head:
            self._queue.popleft()
            self._own(self._work(job_id, job, answer))
        else:
            await self._scope.release(answer)  # withdrawn while the claim was in flight
        return False

    async def _work(self, job_id: str, job: Job, granted: GrantedClaim) -> None:
        try:
            self.ran.append(job_id)
            await job()
        finally:
            self._own(self._give_back(granted))

    async def _give_back(self, granted: GrantedClaim) -> None:
        await self._scope.release(granted)
        self._released = True
