"""D-250: which failures are terminal, and which are left alone unless asked for."""

from typing import cast, get_args

from .._errors import (
    ControllerClosedError,
    InvalidJobOptionsError,
    JobCancelledError,
    RejectedError,
    RetryExhaustedError,
    TimedOutError,
)
from .._events import OutcomeClass

_ALWAYS_TERMINAL = (JobCancelledError, ControllerClosedError, InvalidJobOptionsError)
_NOT_BY_DEFAULT = (RejectedError, TimedOutError, RetryExhaustedError)
_CLASSES = frozenset(get_args(OutcomeClass))
RETRYABLE: frozenset[OutcomeClass] = frozenset({"throttled", "overloaded", "transient-failure"})


def _holds(error: BaseException, kinds: tuple[type[BaseException], ...]) -> bool:
    # A TaskGroup inside the function wraps a refusal or a cancellation in a group.
    if isinstance(error, kinds):
        return True
    if not isinstance(error, BaseExceptionGroup):
        return False
    group = cast("BaseExceptionGroup[BaseException]", error)
    return any(_holds(inner, kinds) for inner in group.exceptions)


def is_terminal(error: Exception) -> bool:
    """Whether no `on=` or `classify=` may retry `error`."""
    return _holds(error, _ALWAYS_TERMINAL)


def default_class(error: Exception) -> OutcomeClass:
    """The class of `error` when the caller gave no classifier."""
    return "ignore" if _holds(error, _NOT_BY_DEFAULT) else "transient-failure"


def checked_class(verdict: object) -> OutcomeClass:
    """Return what `classify` answered if it is one of the outcome classes."""
    if not isinstance(verdict, str) or verdict not in _CLASSES:
        raise ValueError(
            f"classify must return one of {', '.join(sorted(_CLASSES))}, got {verdict!r:.40}"
        )
    return cast("OutcomeClass", verdict)
