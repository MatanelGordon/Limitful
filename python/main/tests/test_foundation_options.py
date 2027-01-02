"""Option values, job option parsing, and `current_job`."""

import asyncio
import dataclasses
import math
from collections.abc import Callable
from datetime import timedelta

import pytest

from limitful import (
    FixedWindow,
    InvalidJobOptionsError,
    JobInfo,
    JobOptions,
    ManualQuota,
    RateJobOptions,
    RefillQuota,
    Reject,
    ResetQuota,
    SlidingWindow,
    StartEstimate,
    TokenBucket,
    UnboundedWait,
    Wait,
    current_job,
)
from limitful._options import (
    DEFAULT_CHILD_MAX_QUEUED,
    DEFAULT_MAX_QUEUED,
    ParsedJobOptions,
    clear_current_job,
    parse_job_options,
    require_int,
    reset_current_job,
    set_current_job,
)

VALUES: list[object] = [
    Reject(),
    Wait(max_waiting=1),
    UnboundedWait(),
    FixedWindow(),
    SlidingWindow(),
    TokenBucket(capacity=1),
    TokenBucket(5, 0),
    ManualQuota(capacity=5, initial_credits=0),
    RefillQuota(capacity=5, initial_credits=5, credits=9, every=1),
    ResetQuota(capacity=5, credits=5, every=timedelta(days=1)),
    StartEstimate(at=1.0, starts_in=0.5, basis="computed"),
    JobInfo(id="j", controller="c", task_name="t", group=None),
]


def test_portable_queue_defaults() -> None:
    assert (DEFAULT_MAX_QUEUED, DEFAULT_CHILD_MAX_QUEUED) == (1024, 32)


@pytest.mark.parametrize("value", VALUES, ids=[type(value).__name__ for value in VALUES])
def test_option_values_are_frozen_equatable_values(value: object) -> None:
    assert dataclasses.is_dataclass(value) and not isinstance(value, type)
    assert value == dataclasses.replace(value)
    assert hash(value) == hash(dataclasses.replace(value))
    assert not hasattr(value, "__dict__")
    for field in dataclasses.fields(value):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(value, field.name, None)


@pytest.mark.parametrize(
    ("build", "kind", "field"),
    [
        (lambda: Wait(max_waiting=0), ValueError, "Wait.max_waiting"),
        (lambda: Wait(max_waiting=-1), ValueError, "Wait.max_waiting"),
        (lambda: Wait(max_waiting=1.5), TypeError, "Wait.max_waiting"),  # type: ignore[arg-type]  # the untyped caller
        (lambda: Wait(max_waiting=True), TypeError, "Wait.max_waiting"),
        (lambda: TokenBucket(capacity=0), ValueError, "TokenBucket.capacity"),
        (lambda: TokenBucket(5, initial_tokens=-1), ValueError, "TokenBucket.initial_tokens"),
        (lambda: TokenBucket(5, initial_tokens=6), ValueError, "TokenBucket.initial_tokens"),
        (lambda: ManualQuota(capacity=0, initial_credits=0), ValueError, "ManualQuota.capacity"),
        (
            lambda: ManualQuota(capacity=5, initial_credits=6),
            ValueError,
            "ManualQuota.initial_credits",
        ),
        (
            lambda: ManualQuota(capacity=5, initial_credits=-1),
            ValueError,
            "ManualQuota.initial_credits",
        ),
        (
            lambda: RefillQuota(capacity=0, initial_credits=0, credits=1, every=1),
            ValueError,
            "RefillQuota.capacity",
        ),
        (
            lambda: RefillQuota(capacity=5, initial_credits=6, credits=1, every=1),
            ValueError,
            "RefillQuota.initial_credits",
        ),
        (
            lambda: RefillQuota(capacity=5, initial_credits=0, credits=0, every=1),
            ValueError,
            "RefillQuota.credits",
        ),
        (
            lambda: RefillQuota(capacity=5, initial_credits=0, credits=1, every=0),
            ValueError,
            "RefillQuota.every",
        ),
        (lambda: ResetQuota(capacity=0, credits=1, every=1), ValueError, "ResetQuota.capacity"),
        (lambda: ResetQuota(capacity=5, credits=0, every=1), ValueError, "ResetQuota.credits"),
        (lambda: ResetQuota(capacity=5, credits=6, every=1), ValueError, "ResetQuota.credits"),
        (lambda: ResetQuota(capacity=5, credits=5, every=-1), ValueError, "ResetQuota.every"),
        (
            lambda: ResetQuota(capacity=5, credits=5, every="1"),  # type: ignore[arg-type]  # the untyped caller
            TypeError,
            "ResetQuota.every",
        ),
    ],
)
def test_invalid_values_name_the_field(
    build: Callable[[], object], kind: type[Exception], field: str
) -> None:
    with pytest.raises(kind, match=field):
        build()


def test_require_int_returns_the_value() -> None:
    assert require_int(3, "concurrency", minimum=1) == 3


def _parse(options: JobOptions, *, allow_cost: bool = True) -> ParsedJobOptions:
    return parse_job_options(options, method="run", allow_cost=allow_cost, source="api")


# JO-002 (helper only): every JobOptions field is independently optional (parsing level).
@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({}, ParsedJobOptions()),
        ({"id": "a"}, ParsedJobOptions(id="a")),
        ({"priority": -3}, ParsedJobOptions(priority=-3)),
        ({"deadline": 0.5}, ParsedJobOptions(deadline=0.5)),
        ({"deadline": timedelta(seconds=2)}, ParsedJobOptions(deadline=2.0)),
        ({"deadline": 0}, ParsedJobOptions(deadline=0.0)),
        ({"cost": 10}, ParsedJobOptions(cost=10)),
    ],
)
def test_each_option_is_optional(options: JobOptions, expected: ParsedJobOptions) -> None:
    assert _parse(options) == expected


def test_defaults_are_neutral_priority_and_unit_cost() -> None:
    parsed = _parse({})

    assert (parsed.id, parsed.priority, parsed.deadline, parsed.cost) == (None, 0, None, 1)


def test_rate_options_are_job_options() -> None:
    options: RateJobOptions = {"priority": 8, "deadline": 0.2}

    assert parse_job_options(
        options, method="run", allow_cost=False, source="api"
    ) == ParsedJobOptions(priority=8, deadline=0.2)


def test_parsed_options_are_frozen_copies() -> None:
    options: JobOptions = {"priority": 1}
    parsed = _parse(options)

    options["priority"] = 9

    assert parsed.priority == 1
    with pytest.raises(dataclasses.FrozenInstanceError):
        parsed.priority = 2  # type: ignore[misc]  # proving it is frozen


def test_an_unknown_keyword_is_a_type_error_with_the_documented_message() -> None:
    with pytest.raises(TypeError) as info:
        parse_job_options({"expand": True}, method="run", allow_cost=True, source="api")

    assert str(info.value) == (
        "run() got an unexpected keyword 'expand'; bind the job's keyword "
        "arguments with functools.partial"
    )
    assert not isinstance(info.value, InvalidJobOptionsError)


@pytest.mark.parametrize("method", ["slot", "can_start_now", "estimated_start_at"])
def test_only_run_is_told_to_bind_arguments(method: str) -> None:
    with pytest.raises(TypeError) as info:
        parse_job_options({"nope": 1}, method=method, allow_cost=True, source="api")

    assert str(info.value) == f"{method}() got an unexpected keyword 'nope'"


def test_an_unknown_keyword_wins_over_a_bad_value() -> None:
    with pytest.raises(TypeError, match="expand"):
        parse_job_options({"cost": 0, "expand": 1}, method="run", allow_cost=True, source="api")


# JO-006 (helper only): zero, negative, non-finite and non-integral cost fail at submission (parsing level).
@pytest.mark.parametrize("cost", [0, -1, 1.5, 2.0, math.inf, math.nan, True, "1", None])
def test_invalid_cost(cost: object) -> None:
    with pytest.raises(InvalidJobOptionsError, match="cost"):
        parse_job_options({"cost": cost}, method="run", allow_cost=True, source="api")


# JO-008 (helper only): a supplied cost is refused where it is not supported, never ignored.
@pytest.mark.parametrize("cost", [1, 5])
def test_cost_is_refused_where_unsupported(cost: int) -> None:
    with pytest.raises(InvalidJobOptionsError, match="cost") as info:
        _parse({"cost": cost}, allow_cost=False)

    assert info.value.source == "api"
    assert info.value.job_id is None
    assert "cost" in info.value.reason
    assert isinstance(info.value, ValueError)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("id", ""),
        ("id", 7),
        ("id", None),
        ("priority", 1.5),
        ("priority", True),
        ("priority", "high"),
        ("priority", None),
        ("deadline", -0.1),
        ("deadline", math.inf),
        ("deadline", math.nan),
        ("deadline", "soon"),
        ("deadline", None),
    ],
)
def test_invalid_values_are_job_option_errors(key: str, value: object) -> None:
    with pytest.raises(InvalidJobOptionsError, match=key):
        parse_job_options({key: value}, method="run", allow_cost=True, source="api")


def test_current_job_is_absent_outside_a_job() -> None:
    assert current_job() is None


def test_current_job_can_be_set_and_restored_when_nested() -> None:
    outer = JobInfo("1", "a", "t", None)
    inner = JobInfo("2", "b", "u", "g")

    outer_token = set_current_job(outer)
    inner_token = set_current_job(inner)
    assert current_job() is inner
    reset_current_job(inner_token)
    assert current_job() is outer
    reset_current_job(outer_token)

    assert current_job() is None


async def test_current_job_follows_the_context_into_a_task() -> None:
    info = JobInfo("1", "a", "t", None)
    seen: list[JobInfo | None] = []

    async def job() -> None:
        seen.append(current_job())

    token = set_current_job(info)
    task = asyncio.create_task(job())
    reset_current_job(token)
    await task

    assert seen == [info]
    assert current_job() is None


def test_the_current_job_can_be_cleared_and_restored() -> None:
    info = JobInfo("j-1", "task", "controller", None)
    outer = set_current_job(info)

    cleared = clear_current_job()
    assert current_job() is None
    reset_current_job(cleared)

    assert current_job() is info
    reset_current_job(outer)
