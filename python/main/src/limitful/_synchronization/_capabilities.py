"""What each controller requires of a scope, and the check at construction (D-150)."""

from collections.abc import Set as AbstractSet
from typing import cast, get_args

from .._errors import describe
from ._types import Capability, SynchronizationScope

# Every coordinated utility needs these: the outage rule divides by the last known
# instance count (D-199). A loose scope needs nothing else.
LOOSE_CAPABILITIES: frozenset[Capability] = frozenset({"membership", "health-and-degradation"})

RATE_CAPABILITIES: frozenset[Capability] = LOOSE_CAPABILITIES | frozenset[Capability](
    {
        "atomic-concurrency-claim",
        "idempotent-identities",
        "leases",
    }
)
THROUGHPUT_CAPABILITIES: frozenset[Capability] = LOOSE_CAPABILITIES | frozenset[Capability](
    {
        "atomic-throughput-reservation",
        "authoritative-time",
        "idempotent-identities",
        "configuration-epoch",
    }
)
GROUPED_CAPABILITIES: frozenset[Capability] = LOOSE_CAPABILITIES | frozenset[Capability](
    {
        "atomic-grouped-claim",
        "idempotent-identities",
        "leases",
    }
)


def _declared(capabilities: object, scope_name: str) -> AbstractSet[object]:
    if not isinstance(capabilities, AbstractSet):
        raise TypeError(
            f"scope {describe(scope_name)} must declare its capabilities as a frozenset, "
            f"got {type(capabilities).__name__}"
        )
    return cast("AbstractSet[object]", capabilities)


def require_capabilities(
    scope: SynchronizationScope, needed: frozenset[Capability], *, utility: str
) -> None:
    """Raise `ValueError` unless `scope` declares what `utility` needs.

    `needed` is the utility's requirement for an accurate scope, one of the sets
    above. A loose scope is only asked for membership and health.
    """
    if not callable(getattr(scope, "claim", None)):
        raise TypeError(
            f"synchronization must be a scope from provider.scope(name), got {type(scope).__name__}"
        )
    if scope.status().mode == "loose":
        needed = LOOSE_CAPABILITIES
    declared = _declared(scope.capabilities, scope.name)
    missing = {name for name in needed | LOOSE_CAPABILITIES if name not in declared}
    if missing:
        # In the order of the Literal, so the message is stable.
        names = ", ".join(repr(name) for name in get_args(Capability) if name in missing)
        raise ValueError(f"{utility} requires {names} from scope {describe(scope.name)}")
