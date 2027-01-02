"""How a limit is divided, and the claims a process counts by itself.

Every instance takes `limit // instances`, and the remainder goes to the first
instances by id, so the shares add up to the limit exactly when all of them see
the same membership. With more instances than the limit, some healthy ones get
none. A degraded instance always has at least one: none fails closed (D-199).
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from .._options import require_int
from .._synchronization import SynchronizationClaim


@dataclass(frozen=True, slots=True, kw_only=True)
class Outage:
    """What a synchronizer does while Redis is away.

    `startup_local_share` is the share of an instance that starts during an
    outage; without one it is the utility's own limit.
    """

    membership: Literal["frozen"] = "frozen"
    startup_local_share: int | None = None

    def __post_init__(self) -> None:
        if self.membership != "frozen":
            raise ValueError(
                f"membership must be 'frozen', the only defined policy (D-084), "
                f"got {self.membership!r}"
            )
        if self.startup_local_share is not None:
            require_int(self.startup_local_share, "startup_local_share", minimum=1)


def split(limit: int, instances: int, rank: int) -> int:
    """The share of the instance at `rank`, from 0, among `instances`."""
    return (limit - rank + instances - 1) // instances


def degraded_share(limit: int, instances: int | None, rank: int, startup: int | None) -> int:
    """The share while Redis is away; `instances` is `None` if never learned."""
    if instances is None:
        return limit if startup is None else min(startup, limit)
    return min(limit, max(1, split(limit, instances, rank)))


@dataclass(slots=True)
class Held:
    """A claim this process holds, and where Redis knows it if it does."""

    group: str | None
    cost: int
    member: str = ""
    keys: tuple[str, ...] = ()
    # Redis may hold it, so ending it must remove it there.
    written: bool = False


class Ledger:
    """The claims of one scope held here: a set of ids, and the totals from it."""

    def __init__(self) -> None:
        self._claims: dict[str, Held] = {}
        self._total = 0
        self._groups: dict[str, int] = {}

    def __contains__(self, claim_id: str) -> bool:
        return claim_id in self._claims

    def __len__(self) -> int:
        return len(self._claims)

    def items(self) -> list[tuple[str, Held]]:
        return list(self._claims.items())

    def fits(self, request: SynchronizationClaim, share: Callable[[int], int]) -> bool:
        """Whether one more claim stays within the shares of the group and the ceiling."""
        cost = request.cost
        if request.global_limit is not None and self._total + cost > share(request.global_limit):
            return False
        used = self._total if request.group is None else self._groups.get(request.group, 0)
        return used + cost <= share(request.limit)

    def add(self, claim_id: str, held: Held) -> None:
        if claim_id in self._claims:
            return
        self._claims[claim_id] = held
        self._count(held.group, held.cost)

    def pop(self, claim_id: str) -> Held | None:
        held = self._claims.pop(claim_id, None)
        if held is not None:
            self._count(held.group, -held.cost)
        return held

    def clear(self) -> None:
        self._claims.clear()
        self._groups.clear()
        self._total = 0

    def _count(self, group: str | None, cost: int) -> None:
        self._total += cost
        if group is None:
            return
        used = self._groups.get(group, 0) + cost
        if used:
            self._groups[group] = used
        else:
            del self._groups[group]
