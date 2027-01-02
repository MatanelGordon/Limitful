"""From `group=` and `group_by` to a group name. Pure functions.

A static controller has a fixed set of names, so a bad `group_by` is the
caller's own bug and propagates unchanged. A dynamic controller reports a
failing resolver as `GroupResolutionError` (PY-008).
"""

import inspect
from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import cast

from .._errors import GroupResolutionError, UnmatchedGroupError, describe
from ._config import Group


def require_group_by(group_by: object) -> None:
    """Refuse, at `wrap` time, a `group_by` that cannot return a name."""
    if not callable(group_by):
        raise TypeError(f"group_by must be a function, got {type(group_by).__name__}")
    if inspect.iscoroutinefunction(group_by):
        raise TypeError("group_by must be a synchronous function; it runs on every call")


def _plain_name(value: object, what: str) -> str:
    if not isinstance(value, str):
        if inspect.iscoroutine(value):
            value.close()  # it will never run, so do not leave a "never awaited" warning
        raise TypeError(f"{what} must be a str, got {type(value).__name__}")
    # A `str` enum member formats as `Plan.PRO`; its value is the name.
    return str.__str__(value)


def static_groups(groups: object, *, default_group: object) -> Mapping[str, Group]:
    """Validate a static declaration and return a read-only copy of it."""
    if not isinstance(groups, Mapping):
        raise TypeError(f"groups must be a mapping of name to Group, got {type(groups).__name__}")
    copied: dict[str, Group] = {}
    for key, group in cast("Mapping[object, object]", groups).items():
        name = _plain_name(key, "a group name")
        if not name:
            raise ValueError("a group name must not be empty")
        if not isinstance(group, Group):
            raise TypeError(f"groups[{name!r}] must be a Group, got {type(group).__name__}")
        copied[name] = group
    if not copied:
        raise ValueError("groups must not be empty")
    if default_group is not None and _plain_name(default_group, "default_group") not in copied:
        raise ValueError(
            f"default_group {describe(default_group)} is not one of the groups {list(copied)}"
        )
    return MappingProxyType(copied)


def route_static(
    group: object,
    groups: Mapping[str, object],
    *,
    default_group: str | None,
    source: str,
) -> str:
    """The static group that `group` names, or the default group.

    Raises `UnmatchedGroupError` when neither exists, and `TypeError` for a
    value that is not a str.
    """
    name = _plain_name(group, "a group name")
    if name in groups:
        return name
    if default_group is not None:
        return default_group
    raise UnmatchedGroupError(name, source=source)


def _resolution_failed(source: str, reason: str, cause: Exception) -> GroupResolutionError:
    error = GroupResolutionError("", message=reason, source=source)
    error.__cause__ = cause
    return error


def dynamic_key(group: object, *, source: str) -> str:
    """Check the name given as `group=` to a dynamic controller.

    A value that is not a str is a `TypeError`; an empty one is a
    `GroupResolutionError`.
    """
    name = _plain_name(group, "group")
    if not name:
        cause = ValueError("a group name must not be empty")
        raise _resolution_failed(source, str(cause), cause)
    return name


def resolve_dynamic_key(
    group_by: Callable[..., object],
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
    *,
    source: str,
) -> str:
    """Run `group_by` on the call's arguments and return the group name it gave.

    Any failure, an unusable result included, is a `GroupResolutionError` whose
    `__cause__` says why. Its `group` is empty: no name was resolved.
    """
    try:
        name = _plain_name(group_by(*args, **kwargs), "the result of group_by")
        if not name:
            raise ValueError("group_by returned an empty group name")
    except Exception as error:
        raise _resolution_failed(source, "group_by gave no group name", error) from error
    return name
