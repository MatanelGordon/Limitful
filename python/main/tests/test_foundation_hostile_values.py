"""A value whose `__repr__` and `__str__` raise must not replace a library message."""

import asyncio
import contextvars
import functools
import inspect
from collections.abc import Callable
from typing import Any, cast

import pytest
from _groups_helpers import FakeChild, one_slot

from limitful import (
    ClaimIdentity,
    DefaultOverclockPolicy,
    DeniedClaim,
    FixedWindow,
    Group,
    GroupConfig,
    InMemorySynchronization,
    InvalidJobOptionsError,
    ManualQuota,
    RateController,
    SynchronizationClaim,
    ThroughputRule,
    TokenBucket,
)
from limitful._adaptive import AdaptiveSample
from limitful._adaptive._engine import AdaptiveEngine
from limitful._events import EventHub
from limitful._groups import GroupTable, static_groups
from limitful._resource import CloseMode, Resource
from limitful._scheduler._jobs import Job, JobState
from limitful._synchronization._capabilities import RATE_CAPABILITIES, require_capabilities
from limitful.testing import ManualClock, settle


def _refuse(self: object) -> str:
    raise RuntimeError("hostile")


class _Object:
    __repr__ = __str__ = _refuse


class _Str(str):
    __repr__ = __str__ = _refuse


class _Int(int):
    __repr__ = __str__ = _refuse


class _Float(float):
    __repr__ = __str__ = _refuse


# `Any`: these are the values untyped callers pass.
def hostile() -> Any:
    return _Object()


def hostile_str(value: str) -> Any:
    return _Str(value)


def hostile_int(value: int) -> Any:
    return _Int(value)


def hostile_float(value: float) -> Any:
    return _Float(value)


def _controller() -> RateController:
    return RateController(1)


def _identity(scope: str = "s") -> ClaimIdentity:
    return ClaimIdentity(
        scope=scope, instance_incarnation="i", controller="c", job_id="j", reservation=1
    )


class _Scope:
    """A scope as a provider of the caller's own might write it."""

    def __init__(self, capabilities: object) -> None:
        self.name = hostile_str("s")
        self.capabilities = capabilities

    def claim(self) -> None:
        pass

    def status(self) -> Any:
        return type("Status", (), {"mode": "accurate"})()


class _Closing(Resource):
    def __init__(self, failure: BaseException) -> None:
        super().__init__(kind="closing", name=hostile_str("closing"))
        self.failure = failure

    def _begin_close(self, mode: CloseMode) -> None:
        pass

    def _escalate_close(self) -> None:
        pass

    async def _wait_closed(self) -> None:
        raise self.failure


async def _on_another_loop() -> None:
    controller = RateController(1, name=hostile_str("x"))
    await controller.aclose()
    await asyncio.to_thread(asyncio.run, controller.aclose())


async def _not_awaitable() -> None:
    untyped = cast("Any", _controller().wrap(name=hostile_str("x")))
    await untyped(lambda: 1)()


async def _claim(request: SynchronizationClaim) -> None:
    await InMemorySynchronization().scope(hostile_str("s")).claim(request)


def _policy(*, nominal: int = 1, safety: Any = None) -> DefaultOverclockPolicy:
    return DefaultOverclockPolicy(
        nominal=nominal,
        safety=safety,
        enter_after=1.0,
        exit_after=1.0,
        max_duration=60.0,
        cooldown=1.0,
    )


def _safety_reading() -> None:
    policy = _policy(safety=hostile)
    sample = AdaptiveSample(
        nominal=1,
        effective=1,
        minimum=1,
        maximum=1,
        utilization=0.0,
        queued=0,
        outcomes={},
        at=0.0,
    )
    policy(policy.initial_state(), sample)


def _engine() -> AdaptiveEngine:
    return AdaptiveEngine(_policy(), ceiling=2, classify=lambda _: hostile())


def _classified_outcome() -> None:
    error = _engine().record_failure(OSError()).error
    assert error is not None
    raise error


# (the call, the error it must still raise, a part of its message)
CASES: dict[str, tuple[Callable[[], object], type[Exception], str]] = {
    "job-id": (
        lambda: _controller().can_start_now(id=hostile_str("")),
        InvalidJobOptionsError,
        "id must be",
    ),
    "priority": (
        lambda: _controller().can_start_now(priority=hostile()),
        InvalidJobOptionsError,
        "priority must be",
    ),
    "deadline": (
        lambda: _controller().can_start_now(deadline=hostile_float(-1.0)),
        InvalidJobOptionsError,
        "deadline must be",
    ),
    "unknown-keyword": (
        lambda: _controller().can_start_now(**cast("dict[str, Any]", {hostile_str("nope"): 1})),
        TypeError,
        "unexpected keyword",
    ),
    "below-minimum": (
        lambda: RateController(hostile_int(0)),
        ValueError,
        "concurrency must be at least",
    ),
    "above-capacity": (
        lambda: TokenBucket(capacity=5, initial_tokens=hostile_int(9)),
        ValueError,
        "must not exceed the capacity",
    ),
    "quota-above-capacity": (
        lambda: ManualQuota(capacity=hostile_int(5), initial_credits=hostile_int(9)),
        ValueError,
        "must not exceed the capacity",
    ),
    "duration": (
        lambda: RateController(1, execution_timeout=hostile_float(-1.0)),
        ValueError,
        "execution_timeout must be",
    ),
    "close-mode": (lambda: _controller().aclose(mode=hostile()), ValueError, "mode must be"),
    "other-loop": (_on_another_loop, RuntimeError, "bound to another event loop"),
    "lifecycle-invariant": (
        lambda: _Closing(OSError())._transition("running"),
        RuntimeError,
        "cannot go from",
    ),
    "leaked-cancellation": (
        lambda: _Closing(asyncio.CancelledError()).aclose(),
        RuntimeError,
        "CancelledError",
    ),
    "overflow": (lambda: RateController(1, overflow=hostile()), TypeError, "overflow must be"),
    "group-overflow": (
        lambda: Group(concurrency=1, overflow=hostile()),
        TypeError,
        "overflow must be",
    ),
    "group-strategy": (
        lambda: GroupConfig.throughput(1, per=1.0, max_queued=1, strategy=hostile()),
        TypeError,
        "strategy must be",
    ),
    "group-quota": (
        lambda: GroupConfig.throughput(
            1, per=1.0, max_queued=1, strategy=FixedWindow(), quota=hostile()
        ),
        TypeError,
        "quota must be",
    ),
    "default-group": (
        lambda: static_groups({"a": Group(concurrency=1)}, default_group=hostile_str("b")),
        ValueError,
        "is not one of the groups",
    ),
    "wrap-name": (
        lambda: _controller().wrap(name=hostile()),
        ValueError,
        "name must be a non-empty string",
    ),
    "not-awaitable": (_not_awaitable, TypeError, "not an awaitable"),
    "job-invariant": (
        lambda: Job(
            id=hostile_str("j"),
            task_name="t",
            group=None,
            priority=0,
            cost=1,
            deadline_at=None,
            execution=cast("Any", None),
            context=contextvars.copy_context(),
            done=asyncio.get_running_loop().create_future(),
        ).move(JobState.SUBMITTED),
        RuntimeError,
        "cannot go from",
    ),
    "capabilities-type": (
        lambda: require_capabilities(
            cast("Any", _Scope([])), RATE_CAPABILITIES, utility="RateController"
        ),
        TypeError,
        "frozenset",
    ),
    "capabilities-missing": (
        lambda: require_capabilities(
            cast("Any", _Scope(frozenset())), RATE_CAPABILITIES, utility="RateController"
        ),
        ValueError,
        "requires",
    ),
    "rate-claim": (
        functools.partial(
            _claim,
            SynchronizationClaim(
                identity=_identity(),
                limit=1,
                rate=ThroughputRule(period=1.0, strategy=FixedWindow()),
            ),
        ),
        ValueError,
        "cannot grant a rate claim",
    ),
    "claim-scope": (
        functools.partial(
            _claim, SynchronizationClaim(identity=_identity(hostile_str("other")), limit=1)
        ),
        ValueError,
        "names scope",
    ),
    "claim-retry": (lambda: DeniedClaim(retry=hostile()), ValueError, "retry must be"),
    "claim-cost": (
        lambda: SynchronizationClaim(identity=_identity(), limit=1, cost=hostile_int(5)),
        ValueError,
        "can never fit",
    ),
    "recorded-outcome": (
        lambda: _engine().record(hostile()),
        ValueError,
        "unknown outcome",
    ),
    "classified-outcome": (_classified_outcome, ValueError, "classify must return"),
    "safety-reading": (_safety_reading, ValueError, "safety must return"),
    "clock-start": (lambda: ManualClock(hostile_float(float("nan"))), ValueError, "start must be"),
    "clock-advance": (
        lambda: ManualClock().advance(hostile_float(-1.0)),
        ValueError,
        "seconds must be",
    ),
}


@pytest.mark.parametrize("case", list(CASES))
async def test_the_library_message_survives_a_hostile_value(case: str) -> None:
    call, expected, fragment = CASES[case]

    with pytest.raises(expected) as info:
        result = call()
        if inspect.isawaitable(result):
            await result

    assert fragment in str(info.value)


def test_overclock_warnings_survive_a_hostile_nominal() -> None:
    policy = _policy(nominal=hostile_int(5))

    assert "nominal=" in policy.check(5)[0]
    assert "is above the ceiling" in policy.check(4)[0]


async def test_a_failed_close_report_survives_a_hostile_name(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = _Closing(OSError("no"))
    closing = asyncio.create_task(resource.aclose())
    await asyncio.sleep(0)
    closing.cancel()
    await settle()

    assert [context["message"].endswith("failed") for context in loop_errors] == [True]


async def test_an_idle_callback_report_survives_a_hostile_name(
    loop_errors: list[dict[str, Any]],
) -> None:
    controller = RateController(1, name=hostile_str("r"))

    def broken() -> None:
        raise OSError("no")

    controller._queue.on_idle = broken

    async def job() -> None:
        return None

    await controller.run(job)
    await settle()

    assert [context["message"].startswith("on_idle of") for context in loop_errors] == [True]


async def test_a_group_close_report_survives_a_hostile_source(
    loop_errors: list[dict[str, Any]],
) -> None:
    table: GroupTable[FakeChild] = GroupTable(
        configure_group=one_slot,
        create_child=FakeChild,
        idle_time_to_live=10.0,
        max_active_groups=1,
        source=hostile_str("tenants"),
        hub=EventHub(),
    )
    table.submit("a", 0.0, lambda child: child).close_error = OSError("no")

    table.expire(10.0)  # an eviction reports; `dispose` would raise instead

    assert [context["message"].startswith("closing a group") for context in loop_errors] == [True]
