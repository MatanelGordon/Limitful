"""`Group` and `GroupConfig`: what they hold and what they refuse."""

import copy
import dataclasses
from datetime import timedelta
from typing import Any

import pytest

from limitful import (
    FixedWindow,
    Group,
    GroupConfig,
    ManualQuota,
    Reject,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
    UnboundedWait,
    Wait,
)
from limitful.testing import ManualClock

# Calls that a type checker would refuse are made through `Any`.
ANY_GROUP: Any = Group
ANY_CONFIG: Any = GroupConfig


def rate(**options: Any) -> GroupConfig:
    result: GroupConfig = ANY_CONFIG.rate(8, **{"max_queued": 10, **options})
    return result


def throughput(**options: Any) -> GroupConfig:
    defaults = {"strategy": FixedWindow(), "max_queued": 10}
    result: GroupConfig = ANY_CONFIG.throughput(100, 1.0, **{**defaults, **options})
    return result


# --- Group -----------------------------------------------------------------


def test_group_defaults_are_the_portable_queue_options() -> None:
    group = Group(concurrency=4)

    assert (group.concurrency, group.max_queued, group.overflow) == (4, 1024, Reject())
    assert group.pre_admission_timeout is None
    assert group.queue_wait_timeout is None
    assert group.execution_timeout is None


def test_group_keeps_the_options_it_was_given() -> None:
    group = Group(
        concurrency=2,
        max_queued=5,
        overflow=Wait(max_waiting=3),
        pre_admission_timeout=1.0,
        queue_wait_timeout=timedelta(seconds=2),
        execution_timeout=3.0,
    )

    assert group.overflow == Wait(max_waiting=3)
    assert group.queue_wait_timeout == timedelta(seconds=2)
    assert (group.pre_admission_timeout, group.execution_timeout) == (1.0, 3.0)


def test_group_needs_a_concurrency_and_takes_keywords_only() -> None:
    with pytest.raises(TypeError):
        ANY_GROUP()
    with pytest.raises(TypeError):
        ANY_GROUP(4)


def test_group_is_frozen() -> None:
    group = Group(concurrency=1)

    with pytest.raises(dataclasses.FrozenInstanceError):
        group.concurrency = 2  # type: ignore[misc]  # the point of the test


@pytest.mark.parametrize(
    ("options", "error", "message"),
    [
        ({"concurrency": 0}, ValueError, "concurrency"),
        ({"concurrency": 1.5}, TypeError, "concurrency"),
        ({"concurrency": True}, TypeError, "concurrency"),
        ({"max_queued": 0}, ValueError, "max_queued"),
        ({"max_queued": None}, TypeError, "max_queued"),
        ({"overflow": "reject"}, TypeError, "overflow"),
        ({"pre_admission_timeout": 0}, ValueError, "pre_admission_timeout"),
        ({"queue_wait_timeout": -1.0}, ValueError, "queue_wait_timeout"),
        ({"execution_timeout": float("inf")}, ValueError, "execution_timeout"),
        ({"execution_timeout": "3"}, TypeError, "execution_timeout"),
    ],
)
def test_group_refuses_a_bad_value_by_name(
    options: dict[str, object], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        ANY_GROUP(**{"concurrency": 1, **options})


# --- GroupConfig -------------------------------------------------------------


# DGC-030 (helper only): an omitted `per` is a rate policy.
def test_a_rate_config_has_no_period_and_limit_is_its_ceiling() -> None:
    config = GroupConfig.rate(8, max_queued=100)

    assert (config.limit, config.per, config.max_queued) == (8, None, 100)
    assert (config.strategy, config.quota, config.smooth) == (None, None, False)
    assert config.minimum_start_spacing is None
    assert config.overflow == Reject()
    assert (config.adaptive, config.classify, config.synchronization, config.clock) == (
        None,
        None,
        None,
        None,
    )


def test_a_throughput_config_keeps_its_period_and_strategy() -> None:
    quota = ResetQuota(capacity=10, credits=10, every=60.0)
    config = GroupConfig.throughput(
        60,
        per=timedelta(minutes=1),
        strategy=TokenBucket(capacity=5),
        max_queued=60,
        minimum_start_spacing=0.5,
        smooth=True,
        quota=quota,
    )

    assert (config.limit, config.per) == (60, timedelta(minutes=1))
    assert config.strategy == TokenBucket(capacity=5)
    assert (config.minimum_start_spacing, config.smooth, config.quota) == (0.5, True, quota)


def test_the_period_may_be_positional() -> None:
    config = GroupConfig.throughput(5, 2.0, strategy=SlidingWindow(), max_queued=5)

    assert config.per == 2.0


# DGC-032 (helper only): either policy holds the shared options.
def test_both_policies_hold_the_shared_child_options() -> None:
    def classify(error: Exception) -> Any:
        return "ignore"

    clock = ManualClock()
    shared: dict[str, object] = {
        "overflow": UnboundedWait(),
        "pre_admission_timeout": 1.0,
        "queue_wait_timeout": 2.0,
        "execution_timeout": 3.0,
        "adaptive": None,
        "classify": classify,
        "synchronization": None,
        "clock": clock,
    }

    for config in (rate(**shared), throughput(**shared)):
        assert config.overflow == UnboundedWait()
        assert config.pre_admission_timeout == 1.0
        assert (config.queue_wait_timeout, config.execution_timeout) == (2.0, 3.0)
        assert config.adaptive is None
        assert config.classify is classify
        assert config.synchronization is None
        assert config.clock is clock


# Nothing enforces these yet, so a value must be refused rather than stored.
@pytest.mark.parametrize("option", ["adaptive", "synchronization"])
def test_an_option_nothing_enforces_yet_is_refused(option: str) -> None:
    message = f"{option}= is not supported for dynamic groups yet"
    with pytest.raises(ValueError, match=message):
        rate(**{option: object()})
    with pytest.raises(ValueError, match=message):
        throughput(**{option: object()})


# DGC-035: a child policy without a queue bound cannot be configured.
def test_max_queued_has_no_default() -> None:
    with pytest.raises(TypeError, match="max_queued"):
        ANY_CONFIG.rate(8)
    with pytest.raises(TypeError, match="max_queued"):
        ANY_CONFIG.throughput(8, 1.0, strategy=FixedWindow())
    with pytest.raises(TypeError, match="max_queued"):
        ANY_CONFIG.rate(8, max_queued=None)
    with pytest.raises(ValueError, match="max_queued"):
        ANY_CONFIG.rate(8, max_queued=0)


# DGC-033: throughput-only options are rejected for a rate group.
@pytest.mark.parametrize(
    "option",
    [
        {"per": 1.0},
        {"strategy": FixedWindow()},
        {"minimum_start_spacing": 0.1},
        {"smooth": True},
        {"quota": ManualQuota(capacity=1, initial_credits=1)},
    ],
)
def test_a_rate_config_refuses_throughput_only_options(option: dict[str, object]) -> None:
    with pytest.raises(TypeError, match=next(iter(option))):
        rate(**option)


# DGC-031 (helper only): a throughput policy requires a strategy; no default is implied.
def test_a_throughput_config_requires_a_strategy_and_a_period() -> None:
    with pytest.raises(TypeError, match="strategy"):
        ANY_CONFIG.throughput(8, 1.0, max_queued=1)
    with pytest.raises(TypeError, match="per"):
        ANY_CONFIG.throughput(8, strategy=FixedWindow(), max_queued=1)
    with pytest.raises(TypeError, match="strategy"):
        throughput(strategy=None)


@pytest.mark.parametrize("option", ["name", "graceful_shutdown_period", "concurrency", "cost"])
def test_owner_level_options_do_not_exist_on_a_child(option: str) -> None:
    with pytest.raises(TypeError, match=option):
        rate(**{option: 1})
    with pytest.raises(TypeError, match=option):
        throughput(**{option: 1})


@pytest.mark.parametrize(
    ("limit", "error"), [(0, ValueError), (-1, ValueError), (1.0, TypeError), (True, TypeError)]
)
def test_a_bad_limit_is_refused_by_name(limit: object, error: type[Exception]) -> None:
    with pytest.raises(error, match="limit"):
        ANY_CONFIG.rate(limit, max_queued=1)
    with pytest.raises(error, match="limit"):
        ANY_CONFIG.throughput(limit, 1.0, strategy=FixedWindow(), max_queued=1)


@pytest.mark.parametrize(
    ("option", "error"),
    [
        ({"overflow": None}, TypeError),
        ({"pre_admission_timeout": 0}, ValueError),
        ({"queue_wait_timeout": -1}, ValueError),
        ({"execution_timeout": float("nan")}, ValueError),
        ({"classify": 3}, TypeError),
        ({"clock": object()}, TypeError),
    ],
)
def test_a_bad_shared_option_is_refused_by_name(
    option: dict[str, object], error: type[Exception]
) -> None:
    with pytest.raises(error, match=next(iter(option))):
        rate(**option)
    with pytest.raises(error, match=next(iter(option))):
        throughput(**option)


def test_an_async_classify_is_refused() -> None:
    async def classify(error: Exception) -> str:
        return "ignore"

    with pytest.raises(TypeError, match="classify"):
        rate(classify=classify)


@pytest.mark.parametrize(
    ("option", "error"),
    [
        ({"strategy": "fixed"}, TypeError),
        ({"minimum_start_spacing": 0}, ValueError),
        ({"smooth": 1}, TypeError),
        ({"quota": 5}, TypeError),
    ],
)
def test_a_bad_throughput_option_is_refused_by_name(
    option: dict[str, object], error: type[Exception]
) -> None:
    with pytest.raises(error, match=next(iter(option))):
        throughput(**option)


@pytest.mark.parametrize("per", [0, -1.0, None, "1s"])
def test_a_bad_period_is_refused(per: object) -> None:
    with pytest.raises((TypeError, ValueError), match="per"):
        ANY_CONFIG.throughput(1, per, strategy=FixedWindow(), max_queued=1)


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [((), {}), ((8,), {}), ((8,), {"max_queued": 1}), ((), {"limit": 8, "max_queued": 1})],
)
def test_there_is_no_public_constructor(args: tuple[object, ...], kwargs: dict[str, Any]) -> None:
    with pytest.raises(TypeError, match=r"GroupConfig\.rate.*GroupConfig\.throughput"):
        ANY_CONFIG(*args, **kwargs)


def test_replace_cannot_skip_validation() -> None:
    config = GroupConfig.rate(1, max_queued=1)

    with pytest.raises(TypeError, match="GroupConfig.rate"):
        dataclasses.replace(config, limit=0)


def test_a_config_is_a_frozen_value() -> None:
    config = GroupConfig.rate(2, max_queued=3)

    with pytest.raises(dataclasses.FrozenInstanceError):
        config.limit = 5  # type: ignore[misc]  # the point of the test
    assert config == GroupConfig.rate(2, max_queued=3)
    assert hash(config) == hash(GroupConfig.rate(2, max_queued=3))
    assert config != GroupConfig.rate(2, max_queued=4)
    assert copy.copy(config) == config
    assert "limit=2" in repr(config)
