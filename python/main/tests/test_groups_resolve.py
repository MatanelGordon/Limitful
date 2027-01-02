"""Group keys: from `group=` and `group_by` to a static group or a dynamic key."""

import ast
import asyncio
from enum import Enum
from pathlib import Path
from typing import Any

import pytest

import limitful._groups
from limitful import Group, GroupResolutionError, UnmatchedGroupError
from limitful._groups import (
    dynamic_key,
    require_group_by,
    resolve_dynamic_key,
    route_static,
    static_groups,
)

GROUPS = {"free": Group(concurrency=1), "pro": Group(concurrency=2)}


class Plan(str, Enum):  # noqa: UP042  # unlike StrEnum, str() gives "Plan.PRO"
    PRO = "pro"


def route(group: object, default_group: str | None = None) -> str:
    return route_static(group, GROUPS, default_group=default_group, source="plans")


# --- static groups -----------------------------------------------------------


# GRC-005 (helper only): an unmatched name goes to the default group.
def test_a_known_name_wins_and_an_unknown_one_goes_to_the_default() -> None:
    assert route("pro", default_group="free") == "pro"
    assert route("trial", default_group="free") == "free"
    assert route("", default_group="free") == "free"


# GRC-006 (helper only): without a default group an unmatched name raises.
@pytest.mark.parametrize("name", ["trial", "", "PRO"])
def test_an_unknown_name_without_a_default_raises(name: str) -> None:
    with pytest.raises(UnmatchedGroupError) as caught:
        route(name)

    assert (caught.value.group, caught.value.source, caught.value.job_id) == (name, "plans", None)


def test_a_str_subclass_resolves_to_the_plain_name() -> None:
    name = route(Plan.PRO)

    assert name == "pro"
    assert type(name) is str


@pytest.mark.parametrize("group", [None, 7, b"pro"])
def test_a_name_that_is_not_a_str_is_a_programming_error(group: object) -> None:
    with pytest.raises(TypeError, match="str"):
        route(group, default_group="free")


def test_a_coroutine_as_a_name_is_closed_and_refused() -> None:
    async def group_by() -> str:
        return "pro"

    # filterwarnings=error would fail the run if the coroutine were left un-awaited.
    with pytest.raises(TypeError, match="str"):
        route(group_by(), default_group="free")


# GRC-012 (helper only): the groups are copied, and the copy cannot be changed.
def test_the_static_groups_cannot_be_changed_after_construction() -> None:
    source = dict(GROUPS)
    groups: Any = static_groups(source, default_group="free")
    source["late"] = Group(concurrency=1)

    assert list(groups) == ["free", "pro"]
    with pytest.raises(TypeError):
        groups["late"] = Group(concurrency=1)


@pytest.mark.parametrize(
    ("groups", "default_group", "error", "message"),
    [
        ({}, None, ValueError, "empty"),
        ([("a", Group(concurrency=1))], None, TypeError, "mapping"),
        ({"": Group(concurrency=1)}, None, ValueError, "group name"),
        ({1: Group(concurrency=1)}, None, TypeError, "group name"),
        ({"a": 1}, None, TypeError, r"groups\['a'\] must be a Group"),
        (GROUPS, "gold", ValueError, "default_group"),
        (GROUPS, 1, TypeError, "default_group"),
    ],
)
def test_a_bad_group_declaration_is_refused(
    groups: Any, default_group: Any, error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        static_groups(groups, default_group=default_group)


# --- group_by ----------------------------------------------------------------


def test_a_synchronous_function_is_a_valid_group_by() -> None:
    require_group_by(str)
    require_group_by(lambda tenant, sku: tenant)


@pytest.mark.parametrize("group_by", [None, "pro", 3])
def test_group_by_must_be_callable(group_by: object) -> None:
    with pytest.raises(TypeError, match="group_by"):
        require_group_by(group_by)


def test_group_by_must_be_synchronous() -> None:
    async def group_by(tenant: str) -> str:
        return tenant

    with pytest.raises(TypeError, match="synchronous"):
        require_group_by(group_by)


# --- dynamic keys ------------------------------------------------------------


def test_group_by_receives_the_calls_own_arguments() -> None:
    seen: list[tuple[object, ...]] = []

    def group_by(tenant: str, sku: str, *, region: str) -> str:
        seen.append((tenant, sku, region))
        return tenant

    key = resolve_dynamic_key(group_by, ("t1", "sku"), {"region": "eu"}, source="tenants")

    assert key == "t1"
    assert seen == [("t1", "sku", "eu")]


# DGC-006 (helper only): a throwing selector fails at submission.
def test_a_raising_group_by_becomes_a_resolution_error() -> None:
    failure = KeyError("tenant")

    def group_by() -> str:
        raise failure

    with pytest.raises(GroupResolutionError) as caught:
        resolve_dynamic_key(group_by, (), {}, source="tenants")

    assert caught.value.__cause__ is failure
    assert (caught.value.group, caught.value.source, caught.value.job_id) == ("", "tenants", None)
    assert "group_by" in str(caught.value)


@pytest.mark.parametrize(("result", "cause"), [(None, TypeError), (5, TypeError), ("", ValueError)])
def test_an_unusable_group_by_result_becomes_a_resolution_error(
    result: object, cause: type[Exception]
) -> None:
    with pytest.raises(GroupResolutionError) as caught:
        resolve_dynamic_key(lambda: result, (), {}, source="tenants")

    assert isinstance(caught.value.__cause__, cause)


def test_an_async_result_is_closed_and_refused() -> None:
    async def lookup() -> str:
        return "t1"

    with pytest.raises(GroupResolutionError):
        resolve_dynamic_key(lambda: lookup(), (), {}, source="tenants")


@pytest.mark.parametrize("failure", [asyncio.CancelledError(), KeyboardInterrupt()])
def test_cancellation_and_process_control_are_never_wrapped(failure: BaseException) -> None:
    def group_by() -> str:
        raise failure

    with pytest.raises(type(failure)):
        resolve_dynamic_key(group_by, (), {}, source="tenants")


def test_an_explicit_group_is_checked_too() -> None:
    assert dynamic_key(Plan.PRO, source="tenants") == "pro"
    assert type(dynamic_key(Plan.PRO, source="tenants")) is str

    with pytest.raises(TypeError, match="str"):
        dynamic_key(3, source="tenants")
    with pytest.raises(GroupResolutionError) as caught:
        dynamic_key("", source="tenants")
    assert isinstance(caught.value.__cause__, ValueError)


def test_every_resolution_error_built_here_has_its_own_message() -> None:
    # The default message of `GroupResolutionError` prints the group, and a
    # dynamic key is often a credential.
    built: list[tuple[str, int, list[str | None]]] = []
    for module in Path(limitful._groups.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(module.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            if getattr(node.func, "id", getattr(node.func, "attr", None)) == "GroupResolutionError":
                built.append((module.name, node.lineno, [word.arg for word in node.keywords]))

    assert built, "the scan found nothing, so it checks nothing"
    assert [site for site in built if "message" not in site[2]] == []
