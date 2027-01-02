"""Shared concrete stub shapes. Protocols describe independently supplied implementations."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self

if TYPE_CHECKING:
    from . import LimitfulEvent, Subscription, SynchronizationScope


class Resource:
    async def __aenter__(self) -> Self:
        raise NotImplementedError

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None,
                        tb: TracebackType | None) -> None:
        raise NotImplementedError

    async def aclose(self, *, mode: Literal["drain", "cancel-pending"] = "drain") -> None:
        raise NotImplementedError

    def subscribe(self, listener: Callable[[LimitfulEvent], None]) -> Subscription:
        raise NotImplementedError


class NamedResource(Resource):
    @property
    def name(self) -> str:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class ScopeStatus:
    """What a scope reports about its coordination right now."""

    mode: Literal["local", "accurate", "loose"]
    state: Literal["healthy", "degraded", "recovering"]
    live_instances: int


@dataclass(frozen=True, slots=True)
class SyncStatus(ScopeStatus):
    """A controller snapshot's view: the scope status plus the share this controller enforces."""

    local_share: int


@dataclass(frozen=True, slots=True)
class ProviderSnapshot(ScopeStatus):
    scopes: Sequence[str]


class Provider(Resource):
    def scope(self, name: str) -> SynchronizationScope:
        raise NotImplementedError

    def snapshot(self) -> ProviderSnapshot:
        raise NotImplementedError
