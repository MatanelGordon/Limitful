"""The "Write your own provider" recipe of docs/python/v1/synchronization-provider.md.

The two classes are copied from the page. Only `httpx` is a stand-in.
"""

import asyncio
import contextlib
import uuid
from collections.abc import Callable
from types import TracebackType
from typing import Literal, Self
from urllib.parse import quote

import _synchronization_httpx as httpx

from limitful import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    LimitfulEvent,
    ProviderSnapshot,
    ScopeStatus,
    Subscription,
    SynchronizationClaim,
    SynchronizationDegraded,
    SynchronizationRecovered,
)

# Declare only what the service guarantees every time ("partial support is no support").
ACCURATE_CONCURRENCY: frozenset[Capability] = frozenset(
    {
        "membership",
        "atomic-concurrency-claim",
        "idempotent-identities",
        "leases",
        "health-and-degradation",
    }
)
HEARTBEAT_EVERY = 10.0


class CoordinationScope:
    def __init__(self, service: "CoordinationService", name: str) -> None:
        self._service = service
        self._name = name
        self._changed = asyncio.Event()

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> frozenset[Capability]:
        return ACCURATE_CONCURRENCY

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        # PUT by claim id is idempotent: repeating an uncertain claim returns the first answer.
        # Concurrency only: this scope declares no rate capability, so request.rate is None.
        url = self._url(request.identity)
        response = await self._service.call("PUT", url, {"limit": request.limit})
        if response.status_code == 409:  # full
            retry_after = response.headers.get("Retry-After")
            if retry_after is None:
                return DeniedClaim(retry="when-signalled")  # ask again after wait_changed()
            return DeniedClaim(retry="at", retry_in=float(retry_after))  # seconds, not an instant
        return GrantedClaim(identity=request.identity)

    async def release(self, claim: GrantedClaim, /) -> None:
        url = self._url(claim.identity)
        await self._service.call("DELETE", url, None)  # 404 counts as released: idempotent
        self.signal()

    async def wait_changed(self) -> None:
        # The event is read before the first suspension, as the contract requires.
        await self._changed.wait()

    def _url(self, identity: ClaimIdentity) -> str:
        # Job ids are free text: unquoted, "a?id=1" and "a?id=2" would be one claim.
        return f"/scopes/{quote(self._name, safe='')}/claims/{quote(identity.claim_id, safe='')}"

    def signal(self) -> None:
        self._changed.set()  # wake every waiter, then start a new generation
        self._changed = asyncio.Event()

    def status(self) -> ScopeStatus:
        return self._service.status()


class CoordinationService:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http
        self._incarnation = str(uuid.uuid4())  # unique per process start; never a PID
        self._scopes: dict[str, CoordinationScope] = {}
        self._listeners: list[Callable[[LimitfulEvent], None]] = []
        self._degraded_since: float | None = None
        self._live_instances = 1
        self._heartbeat: asyncio.Task[None] | None = None

    def scope(self, name: str) -> CoordinationScope:
        return self._scopes.setdefault(name, CoordinationScope(self, name))

    def status(self) -> ScopeStatus:
        return ScopeStatus(
            mode="accurate",
            state="healthy" if self._degraded_since is None else "degraded",
            live_instances=self._live_instances,
        )

    def snapshot(self) -> ProviderSnapshot:
        status = self.status()
        return ProviderSnapshot(
            mode=status.mode,
            state=status.state,
            live_instances=status.live_instances,
            scopes=sorted(self._scopes),
        )

    def subscribe(self, listener: Callable[[LimitfulEvent], None]) -> Subscription:
        self._listeners.append(listener)
        return Subscription(lambda: self._listeners.remove(listener))

    async def call(self, method: str, url: str, body: object) -> httpx.Response:
        """Any exception here means "backend down": the controller uses its local share."""
        try:
            response = await self._http.request(method, url, json=body)
            if response.status_code not in (200, 204, 404, 409):
                response.raise_for_status()
        except httpx.HTTPError:
            self._health(ok=False)
            raise
        self._health(ok=True)
        return response

    def _health(self, *, ok: bool) -> None:
        now = asyncio.get_running_loop().time()
        if ok and self._degraded_since is not None:
            event: LimitfulEvent = SynchronizationRecovered(
                source="coordination", occurred_at=now, degraded_for=now - self._degraded_since
            )
            self._degraded_since = None
        elif not ok and self._degraded_since is None:
            self._degraded_since = now
            event = SynchronizationDegraded(
                source="coordination",
                occurred_at=now,
                scope="*",
                reason="backend-unreachable",
                live_instances=self._live_instances,  # last known membership
            )
        else:
            return
        for listener in list(self._listeners):
            try:
                listener(event)
            except Exception as error:  # a listener must not change what a claim does
                asyncio.get_running_loop().call_exception_handler(
                    {"message": "a coordination listener raised", "exception": error}
                )

    async def _beat(self) -> None:
        while True:
            try:
                response = await self.call("PUT", f"/instances/{self._incarnation}", {"ttl": 45})
                self._live_instances = int(response.json()["live"])
            except httpx.HTTPError:
                pass  # already reported as degraded by call()
            for scope in self._scopes.values():
                scope.signal()  # remote releases are learned on the heartbeat
            await asyncio.sleep(HEARTBEAT_EVERY)

    async def aclose(self, *, mode: Literal["drain", "cancel-pending"] = "drain") -> None:
        if self._heartbeat is not None:
            self._heartbeat.cancel()
            self._heartbeat = None
            # If the service is down, the instance expires by its ttl instead.
            with contextlib.suppress(httpx.HTTPError):
                await self.call("DELETE", f"/instances/{self._incarnation}", None)

    async def __aenter__(self) -> Self:
        self._heartbeat = asyncio.create_task(self._beat())
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()
