"""`RedisSynchronization`: every item takes a claim from Redis before it starts.

A backend failure never reaches the caller. The provider answers from the local
share instead, and brings Redis in line after recovery.

Cancellation: a claim script runs in a task of the provider, so a cancelled
caller leaves it to finish, and what it took is removed then. The same identity
asks again only after that, or the removal could take the new claim with it. A
release records the removal before it first waits, so it is never lost. Whatever
still escapes (a crash, a lost reply) ends with its lease, `stale_after` later.
"""

import asyncio
from collections import Counter
from collections.abc import Coroutine, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any, Literal, TypeVar, overload

from .._errors import ControllerClosedError
from .._events import SynchronizationDegraded, SynchronizationRecovered
from .._options import require_int
from .._resource import CloseMode
from .._synchronization import (
    GROUPED_CAPABILITIES,
    RATE_CAPABILITIES,
    Capability,
    ClaimDecision,
    DeniedClaim,
    GrantedClaim,
    ScopeStatus,
    SynchronizationClaim,
)
from .._time import Clock, duration_seconds
from ._adapter import RedisAdapter
from ._backend import Backend, is_request_error, reason_for
from ._calls import CallSlots
from ._healthcheck import RedisHealthcheck
from ._membership import Guard
from ._provider import Mode, RedisProvider, RedisScope, refuse_wrong_claim
from ._scripts import CLAIM, EXTEND, RELEASE, claim_keys, claim_member
from ._shares import Held, Outage, degraded_share

T = TypeVar("T")

# What became of a claim call: "unknown" may have reached Redis, "unsent" did not
# write anything there.
Answer = Literal["granted", "full", "unknown", "unsent"]

_CAPABILITIES: frozenset[Capability] = RATE_CAPABILITIES | GROUPED_CAPABILITIES

# How long a denied claim waits before it asks again: releases by other
# instances are not announced.
_RECHECK_EVERY = 0.1
# Members per script call, and calls at once: Redis does nothing else during a script.
_BATCH = 500
_CONCURRENT = 16


def _chunks(values: Sequence[T], size: int) -> Iterator[Sequence[T]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _by_keys(
    entries: Iterable[tuple[T, tuple[str, ...]]],
) -> Iterator[tuple[tuple[str, ...], Sequence[T]]]:
    grouped: dict[tuple[str, ...], list[T]] = {}
    for value, keys in entries:
        grouped.setdefault(keys, []).append(value)
    for keys, values in grouped.items():
        for chunk in _chunks(values, _BATCH):
            yield keys, chunk


def _check(request: SynchronizationClaim, scope: str) -> None:
    refuse_wrong_claim(request, scope, "RedisSynchronization")
    # The claim script counts members, so a claim cannot weigh more than one.
    if request.cost != 1:
        raise ValueError(f"cost must be 1 for a concurrency claim, got {request.cost!r} (D-116)")


@dataclass(slots=True)
class _Batch:
    """Removals from one set of keys that wait for their turn together."""

    members: list[str]
    task: "asyncio.Task[None] | None" = None


class _AccurateScope(RedisScope):
    def __init__(self, name: str, provider: "RedisSynchronization") -> None:
        super().__init__(name, provider)
        self._provider = provider
        # Members Redis may still hold although their work is over: their keys,
        # and when their lease has ended in any case.
        self._removals: dict[str, tuple[tuple[str, ...], float]] = {}
        # Keys that refused a call for a reason of their own, and when they last did.
        self._faults: dict[tuple[str, ...], float] = {}
        self._faulty_since = 0.0
        # Claims of cancelled callers that are still being taken back, by claim id.
        self._undoing: dict[str, asyncio.Task[None]] = {}
        # Claims on their way to Redis, from the wait for a call turn to the reply.
        self._asking: dict[str, asyncio.Future[None]] = {}
        # Removals not yet sent, by the keys they are removed from.
        self._batches: dict[tuple[str, ...], _Batch] = {}
        # What ran here at the last recovery that capped it, by group.
        self._ceiling: tuple[Guard, Counter[str | None]] | None = None

    @property
    def capabilities(self) -> frozenset[Capability]:
        return _CAPABILITIES

    def is_busy(self) -> bool:
        return super().is_busy() or bool(self._removals)

    def status(self) -> ScopeStatus:
        status = super().status()
        if self._faults and status.state == "healthy":
            return replace(status, state="degraded")
        return status

    @property
    def is_faulty(self) -> bool:
        return bool(self._faults)

    def failed(self, keys: tuple[str, ...], error: Exception) -> None:
        """Note a failure that is this scope's own; the other scopes keep asking Redis."""
        now = self._provider.now()
        first = not self._faults
        self._faults[keys] = now
        if first:
            self._faulty_since = now
            live = self._provider.live_instances()
            self._provider.announce(
                lambda source, at: SynchronizationDegraded(
                    source, at, scope=self.name, reason=reason_for(error), live_instances=live
                )
            )

    def worked(self, keys: tuple[str, ...]) -> None:
        if self._faults.pop(keys, None) is not None and not self._faults:
            self._mended()

    def _mended(self) -> None:
        if not self._provider.has_faulty_scope():
            since = self._faulty_since
            self._provider.announce(
                lambda source, at: SynchronizationRecovered(source, at, at - since)
            )
        self.signal()

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        """Take a slot in Redis, or from the local share while Redis is away."""
        provider = self._provider
        provider.require_open()
        _check(request, self.name)
        membership = provider.membership
        await membership.ready()
        provider.require_open()
        claim_id = request.identity.claim_id
        while (undoing := self._undoing.get(claim_id)) is not None:
            await asyncio.wait((undoing,))
            provider.require_open()
        decided = self._decided(request, claim_id)
        if decided is not None:
            return decided
        member = claim_member(membership.instance_id, claim_id)
        keys = claim_keys(membership.key_prefix, self.name, request.group)
        held = Held(request.group, 1, member, keys)
        answer: Answer = "unsent"
        if membership.health == "healthy":
            # Registered before the wait for a turn, so that the undoing of an earlier,
            # cancelled claim of this identity does not remove what this one is granted.
            # Whoever waits on it wakes only after what follows has decided, with no await.
            asking = self._asking[claim_id] = asyncio.get_running_loop().create_future()
            try:
                if await provider.calls.take():
                    # Things may have changed while this claim waited for its turn.
                    decided = None if provider.is_closed else self._decided(request, claim_id)
                    healthy = membership.health == "healthy"
                    if decided is not None or provider.is_closed or not healthy:
                        provider.calls.give_back()
                        provider.require_open()
                        if decided is not None:
                            return decided
                    else:
                        answer = await self._ask(request, claim_id, held)
                        if answer == "full":
                            return self._deny_for_now(claim_id)
                        # Without an answer, Redis may or may not have taken it.
                        held.written = answer != "unsent"
            finally:
                asking.set_result(None)
                if self._asking.get(claim_id) is asking:
                    del self._asking[claim_id]
        # A closing provider refuses the calls that wait, and grants nothing itself.
        provider.require_open()
        # The same identity, asked twice at once, may have been answered already.
        if claim_id in self.ledger:
            return GrantedClaim(identity=request.identity)
        # Health may have changed while the call was out, so the reply is judged by
        # what holds now: a recovery may allow no job to be added, and while Redis
        # is away even a grant is a new start, which has to fit the local share.
        healthy = membership.health == "healthy"
        if healthy and not self._within_guard(request):
            if held.written:
                self._discard(claim_id, held)
            return self._deny_for_now(claim_id)
        if (healthy and answer == "granted") or self.ledger.fits(request, self._share):
            self.hold(claim_id, held)
            return GrantedClaim(identity=request.identity)
        if held.written:
            self._discard(claim_id, held)
        if self._faults:
            # A key that is repaired is not announced, so ask again.
            return self._deny_for_now(claim_id)
        return self.deny(claim_id, DeniedClaim(retry="when-signalled"))

    def _decided(self, request: SynchronizationClaim, claim_id: str) -> ClaimDecision | None:
        """The answer that needs no call, if there is one."""
        if claim_id in self.ledger:
            return GrantedClaim(identity=request.identity)
        denied = self.denial(claim_id)
        if denied is not None:
            return denied
        if self._provider.membership.health == "healthy" and not self._within_guard(request):
            return self._deny_for_now(claim_id)
        return None

    def _deny_for_now(self, claim_id: str) -> DeniedClaim:
        return self.deny(claim_id, DeniedClaim(retry="at", retry_in=_RECHECK_EVERY))

    def _within_guard(self, request: SynchronizationClaim) -> bool:
        """Whether a recovery that peers may not have followed yet leaves room."""
        guard = self._provider.membership.guard
        if guard is None:
            return True
        if not self.ledger.fits(request, self._share):
            return False
        if not guard.capped:
            return True
        ceiling = self._ceiling
        running: Counter[str | None] = (
            ceiling[1] if ceiling is not None and ceiling[0] is guard else Counter()
        )
        held = [one for _, one in self.ledger.items()]
        if request.group is None:
            return len(held) < running.total()
        return sum(one.group == request.group for one in held) < running[request.group]

    def cap_at_running(self, guard: Guard) -> None:
        """While `guard` lasts, replace finished jobs and add none."""
        if self._ceiling is None or self._ceiling[0] is not guard:
            self._ceiling = (guard, Counter(one.group for _, one in self.ledger.items()))

    async def release(self, claim: GrantedClaim, /) -> None:
        """Give a claim back; releasing an unknown claim does nothing."""
        provider = self._provider
        provider.require_loop()
        if provider.is_closed:
            return
        membership = provider.membership
        claim_id = claim.identity.claim_id
        # A denied identity holds nothing, here or in Redis.
        if self.forget_denial(claim_id):
            return
        held = self.drop(claim_id)
        if held is None:
            if not membership.is_ready or membership.health != "healthy":
                return
            # Perhaps a claim whose answer the caller never saw.
            member = claim_member(membership.instance_id, claim_id)
            held = Held(None, 1, member, claim_keys(membership.key_prefix, self.name), True)
        if not held.written:
            self.signal()
            return
        self._pend(held.member, held.keys)
        if membership.health != "healthy":
            self.signal()
            return
        await asyncio.wait((self._send_soon(held.member, held.keys),))

    async def reconcile(self) -> None:
        """Extend the leases of what runs here and remove what ended; raises on failure.

        A key's own failure is noted for the scope and does not stop the rest.
        """
        await self.remove_pending()
        held = self.ledger.items()
        for _, one in held:
            one.written = True
        membership = self._provider.membership
        entries = (((claim_id, one.member), one.keys) for claim_id, one in held)
        for keys, chunk in _by_keys(entries):
            members = [member for _, member in chunk]
            try:
                await self._provider.backend.run(EXTEND, keys, [membership.lease_ms, *members])
                self.worked(keys)
                # What ended meanwhile may have been brought back by the extension,
                # so it is removed again, now that the extension has been answered.
                ended = [member for claim_id, member in chunk if claim_id not in self.ledger]
                if ended:
                    for member in ended:
                        self._pend(member, keys)
                    await self._remove(keys, ended)
            except Exception as error:
                if not is_request_error(error):
                    raise
                self.failed(keys, error)
        self._forget_old_faults()

    async def remove_pending(self) -> None:
        self._drop_ended_removals()
        pending = ((member, keys) for member, (keys, _) in list(self._removals.items()))
        for keys, members in _by_keys(pending):
            try:
                await self._remove(keys, members)
            except Exception as error:
                if not is_request_error(error):
                    raise
                self.failed(keys, error)

    def _drop_ended_removals(self) -> None:
        # A lease that has ended needs no removal, and one that can never be sent
        # would otherwise be retried for ever.
        now = self._provider.now()
        for member, (_, ends) in list(self._removals.items()):
            if ends <= now:
                del self._removals[member]
        self.retain()

    def _forget_old_faults(self) -> None:
        # After a lease nothing of a key that was never asked again is left.
        if not self._faults:
            return
        oldest = self._provider.now() - self._provider.membership.lease_ms / 1000
        for keys, at in list(self._faults.items()):
            if at <= oldest:
                self.worked(keys)

    def abandon(self) -> None:
        """Turn every held claim into a pending removal."""
        for _, held in self.ledger.items():
            if held.written:
                self._pend(held.member, held.keys)
        self.ledger.clear()
        self.retain()

    @property
    def has_removals(self) -> bool:
        return bool(self._removals)

    def _share(self, limit: int) -> int:
        instances, rank = self._provider.membership.view()
        return degraded_share(limit, instances, rank, self._provider.outage.startup_local_share)

    async def _ask(self, request: SynchronizationClaim, claim_id: str, held: Held) -> Answer:
        """Redis's answer, or what is known if there is none."""
        membership = self._provider.membership
        limit, ceiling = request.limit, request.global_limit
        if request.group is None:
            limits = [limit if ceiling is None else min(limit, ceiling)]
        else:
            limits = [-1 if ceiling is None else ceiling, limit]
        arguments: list[str | int] = [membership.lease_ms, held.member, *limits]
        call = self._provider.spawn(self._provider.send_claim(self, held.keys, arguments))
        call.add_done_callback(lambda _: self._provider.calls.give_back())
        try:
            await asyncio.wait((call,))
        except asyncio.CancelledError:
            undo = self._provider.spawn(self._undo(call, claim_id, held))
            self._undoing[claim_id] = undo
            raise
        if self._provider.is_closed:
            self._discard(claim_id, held)
            raise ControllerClosedError(source=self._provider.name)
        return call.result()

    async def _undo(self, call: "asyncio.Task[Answer]", claim_id: str, held: Held) -> None:
        """Take back what a cancelled caller's claim may still get."""
        try:
            await asyncio.wait((call,))
            # A retry made before this cancellation was seen is on its way already. Its
            # answer decides: removing now could take back what it is granted.
            while (retry := self._asking.get(claim_id)) is not None:
                await asyncio.wait((retry,))
            removal = self._discard(claim_id, held)
            if removal is not None:
                await asyncio.wait((removal,))
        finally:
            if self._undoing.get(claim_id) is asyncio.current_task():
                del self._undoing[claim_id]

    def _discard(self, claim_id: str, held: Held) -> "asyncio.Task[None] | None":
        """Remove a claim nobody will use; the removal, if it is on its way."""
        if claim_id in self.ledger:
            return None
        self._pend(held.member, held.keys)
        if self._provider.membership.health != "healthy":
            return None
        return self._send_soon(held.member, held.keys)

    def _send_soon(self, member: str, keys: tuple[str, ...]) -> "asyncio.Task[None]":
        """Send a removal at once if a call is free, else with those that wait."""
        batch = self._batches.get(keys)
        if batch is not None and batch.task is not None and len(batch.members) < _BATCH:
            batch.members.append(member)
            return batch.task
        if self._provider.calls.try_take():
            task = self._provider.spawn(self._send(keys, [member]))
            task.add_done_callback(lambda _: self._provider.calls.give_back())
            return task
        batch = self._batches[keys] = _Batch([member])
        batch.task = self._provider.spawn(self._send_batch(keys, batch))
        return batch.task

    async def _send_batch(self, keys: tuple[str, ...], batch: _Batch) -> None:
        calls = self._provider.calls
        taken = await calls.take()
        if self._batches.get(keys) is batch:
            del self._batches[keys]
        if not taken:
            self.signal()  # the removals stay pending until upkeep sends them
            return
        try:
            await self._send(keys, batch.members)
        finally:
            calls.give_back()

    async def _send(self, keys: tuple[str, ...], members: Sequence[str]) -> None:
        membership = self._provider.membership
        generation = membership.generation
        try:
            await self._remove(keys, members)
        except Exception as error:
            if is_request_error(error):
                self.failed(keys, error)
            else:
                membership.lost(error, generation)
        self.signal()

    async def _remove(self, keys: tuple[str, ...], members: Sequence[str]) -> None:
        await self._provider.backend.run(RELEASE, keys, members)
        self.worked(keys)
        for member in members:
            self._removals.pop(member, None)
        self.retain()
        self.signal()

    def _pend(self, member: str, keys: tuple[str, ...]) -> None:
        lease = self._provider.membership.lease_ms / 1000
        self._removals[member] = (keys, self._provider.now() + lease)
        self.retain()


class RedisSynchronization(RedisProvider[_AccurateScope]):
    """The accurate synchronizer: a limit holds exactly across instances while Redis answers.

    Give it a shared `healthcheck`, or the options of one it then owns. It
    coordinates concurrency, plain and grouped, and no rates yet.
    """

    _mode: Mode = "accurate"

    @overload
    def __init__(
        self,
        adapter: RedisAdapter,
        /,
        *,
        key_prefix: str,
        heartbeat_every: float | timedelta,
        stale_after: float | timedelta,
        instance_id: str | None = None,
        backend_timeout: float | timedelta = 0.5,
        outage: Outage | None = None,
        max_concurrent_calls: int = 32,
        clock: Clock | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self,
        adapter: RedisAdapter,
        /,
        *,
        healthcheck: RedisHealthcheck,
        backend_timeout: float | timedelta = 0.5,
        outage: Outage | None = None,
        max_concurrent_calls: int = 32,
        clock: Clock | None = None,
    ) -> None: ...

    def __init__(
        self,
        adapter: RedisAdapter,
        /,
        *,
        healthcheck: RedisHealthcheck | None = None,
        key_prefix: str | None = None,
        heartbeat_every: float | timedelta | None = None,
        stale_after: float | timedelta | None = None,
        instance_id: str | None = None,
        backend_timeout: float | timedelta = 0.5,
        outage: Outage | None = None,
        max_concurrent_calls: int = 32,
        clock: Clock | None = None,
    ) -> None:
        calls = require_int(max_concurrent_calls, "max_concurrent_calls", minimum=1)
        timeout = duration_seconds(backend_timeout, "backend_timeout")
        self._owns_healthcheck = healthcheck is None
        if healthcheck is None:
            if key_prefix is None or heartbeat_every is None or stale_after is None:
                raise TypeError(
                    "pass healthcheck=, or all of key_prefix=, heartbeat_every= and stale_after="
                )
            healthcheck = RedisHealthcheck(
                adapter,
                key_prefix=key_prefix,
                heartbeat_every=heartbeat_every,
                stale_after=stale_after,
                instance_id=instance_id,
                backend_timeout=timeout,
                clock=clock,
            )
        elif any(
            value is not None for value in (key_prefix, heartbeat_every, stale_after, instance_id)
        ):
            raise TypeError(
                "healthcheck= already has key_prefix, heartbeat_every, stale_after and "
                "instance_id: pass it or them, not both"
            )
        super().__init__(
            kind="redis-synchronization", healthcheck=healthcheck, outage=outage, clock=clock
        )
        self.backend = Backend(adapter, timeout=timeout, clock=self._clock)
        self.calls = CallSlots(calls)
        # Script calls that must finish whatever happens to the caller.
        self._working: set[asyncio.Task[object]] = set()

    def live_instances(self) -> int:
        instances, _ = self.membership.view()
        return instances or 1

    def spawn(self, work: Coroutine[Any, Any, T]) -> "asyncio.Task[T]":
        task = asyncio.get_running_loop().create_task(work)
        self._working.add(task)
        task.add_done_callback(self._working.discard)
        return task

    def has_faulty_scope(self) -> bool:
        return any(scope.is_faulty for scope in self.scopes_in_use())

    def health_changed(self) -> None:
        if self.membership.health != "healthy":
            self.calls.refuse_waiting()
        elif (guard := self.membership.guard) is not None and guard.capped:
            for scope in self.scopes_in_use():
                scope.cap_at_running(guard)
        super().health_changed()

    def _begin_close(self, mode: CloseMode) -> None:
        self.calls.refuse_waiting()
        super()._begin_close(mode)

    async def send_claim(
        self, scope: _AccurateScope, keys: tuple[str, ...], args: list[str | int]
    ) -> Answer:
        generation = self.membership.generation
        try:
            granted = await self.backend.run(CLAIM, keys, args) == 1
        except Exception as error:
            if is_request_error(error):
                scope.failed(keys, error)
                return "unsent"
            self.membership.lost(error, generation)
            return "unknown"
        scope.worked(keys)
        return "granted" if granted else "full"

    async def maintain(self) -> None:
        for scopes in _chunks(self.scopes_in_use(), _CONCURRENT):
            await self._all(scope.reconcile() for scope in scopes)

    def _new_scope(self, name: str) -> _AccurateScope:
        return _AccurateScope(name, self)

    async def _on_enter(self) -> None:
        await self.membership.ready()

    async def _wait_closed(self) -> None:
        try:
            # A claim in flight may still take a slot, which has to be given back.
            while self._working:
                await asyncio.wait(self._working)
            await self._give_back()
        finally:
            self._detach()
            if self._owns_healthcheck:
                await self._healthcheck.aclose()

    async def _give_back(self) -> None:
        for scope in self.scopes_in_use():
            scope.abandon()
        if not self.membership.is_ready:
            return
        pending = [scope for scope in self.scopes_in_use() if scope.has_removals]
        generation = self.membership.generation
        try:
            # Tried even while degraded: Redis may be back. The first failure ends
            # it, so an outage costs one timeout, and the leases end the rest.
            for scopes in _chunks(pending, _CONCURRENT):
                await self._all(scope.remove_pending() for scope in scopes)
        except Exception as error:
            self.membership.lost(error, generation)

    async def _all(self, work: Iterable[Coroutine[Any, Any, None]]) -> None:
        for result in await asyncio.gather(*work, return_exceptions=True):
            if isinstance(result, BaseException):
                raise result
