"""Fuzzed group names, resolvers and group configuration of the grouped and dynamic controllers.

The expected routing is computed here from the documented rules: a `str` names the group
of its characters, whatever its class; anything else is refused; an unknown name goes to
the default group of a static controller. Group names may be credentials, so no message
may hold one.

`LIMITFUL_HARDEN_SEEDS=<count>` widens the sweep; a failure names its seed.
"""

import asyncio
import enum
import functools
import inspect
import os
import random
from collections.abc import Callable, Coroutine, Sequence
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    DynamicGroupController,
    FixedWindow,
    Group,
    GroupConfig,
    GroupCreated,
    GroupedRateController,
    GroupResolutionError,
    JobRejected,
    JobStarted,
    LimitfulError,
    Reject,
    SlidingWindow,
    TokenBucket,
    UnmatchedGroupError,
    Wait,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle

SEEDS = int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "0")) or 150
# The last two print alike and are different names.
BASES = (
    "alpha",
    "Alpha",
    "alpha ",
    "alpha\x00",
    "sk-SECRET-1234",
    "\u00e9",
    "e\u0301",
    "0",
    "None",
)


class Sly(str):
    """A str that lies about everything but its characters."""

    def __eq__(self, other: object) -> bool:
        return True

    def __ne__(self, other: object) -> bool:
        return False

    def __hash__(self) -> int:
        return 7

    def __bool__(self) -> bool:
        return False

    def __len__(self) -> int:
        return 0

    def __str__(self) -> str:
        return "somebody-else"

    __repr__ = __str__

    def __format__(self, spec: str) -> str:
        return "somebody-else"


class Plan(str, enum.Enum):  # noqa: UP042  # the older spelling, on purpose
    ALPHA = "alpha"
    SECRET = "sk-SECRET-1234"


class NotACoroutine:
    def __await__(self) -> Any:
        yield


async def _later() -> str:
    return "alpha"


def odd_value(rng: random.Random) -> object:
    base = rng.choice(BASES)
    choices: list[Callable[[], object]] = [
        lambda: base,
        lambda: Sly(base),
        lambda: Plan.ALPHA,
        lambda: Plan.SECRET,
        lambda: "unknown-" + base,
        lambda: "",
        lambda: Sly(""),
        lambda: None,
        lambda: 7,
        lambda: True,
        lambda: base.encode(),
        lambda: [base],
        lambda: (base,),
        lambda: _later(),
        lambda: NotACoroutine(),
    ]
    return rng.choice(choices)()


def plain(value: object) -> str | None:
    """The name a value stands for, or `None` for a value that is no name."""
    return str.__str__(value) if isinstance(value, str) else None


class ResolverError(Exception):
    pass


async def where() -> str | None:
    info = current_job()
    assert info is not None
    return info.group


async def _resolve(call: Callable[[], Any]) -> tuple[object, BaseException | None]:
    try:
        return await call(), None
    except Exception as error:
        return None, error


def _group_by(raises: bool) -> Callable[[object], Any]:
    def group_by(given: object) -> Any:
        if raises:
            raise ResolverError("group_by")
        return given

    return group_by


async def _probe(given: object) -> str | None:
    return await where()


def _submit(
    controller: "GroupedRateController | DynamicGroupController",
    how: str,
    value: object,
    raises: bool,
) -> Coroutine[Any, Any, Any]:
    """One call that names its group by `value`, through `run`, `wrap` or `slot`."""
    if how == "wrap":
        return controller.wrap(_probe, group_by=_group_by(raises))(value)
    if how == "run":
        return controller.run(where, group=value)  # type: ignore[arg-type]

    async def block() -> str | None:
        async with controller.slot(group=value) as info:  # type: ignore[arg-type]
            return info.group

    return block()


async def _static_call(
    controller: GroupedRateController,
    recorder: EventRecorder,
    rng: random.Random,
    names: Sequence[str],
    default: str | None,
) -> None:
    value = odd_value(rng)
    how = rng.choice(["run", "wrap", "slot", "can"])
    raises = rng.random() < 0.15 and how == "wrap"
    name = plain(value)
    expected = None if name is None else name if name in names else default
    before = len(recorder.of_type(JobRejected))
    got: object = None
    error: BaseException | None = None
    try:
        if how == "can":
            controller.can_start_now(value)  # type: ignore[arg-type]
        else:
            got = await _submit(controller, how, value, raises)
    except Exception as caught:
        error = caught
    if inspect.iscoroutine(value):
        value.close()  # a coroutine nobody awaited
    if raises:
        assert isinstance(error, ResolverError), (how, value, error)
    elif name is None:
        assert isinstance(error, TypeError), (how, value, error)
    elif expected is None:
        assert isinstance(error, UnmatchedGroupError), (how, value, error)
        if how != "can":
            events = recorder.of_type(JobRejected)[before:]
            assert [e.reason for e in events] == ["unmatched-group"], events
    else:
        assert error is None, (how, value, error)
        if how != "can":
            assert type(got) is str and got == expected, (how, value, got)


@pytest.mark.parametrize("batch", range(3))
async def test_static_routing_of_odd_names(batch: int) -> None:
    for seed in range(batch * SEEDS // 3, (batch + 1) * SEEDS // 3):
        rng = random.Random(seed)
        names = rng.sample(BASES, rng.randint(1, 4))
        default = rng.choice([None, rng.choice(names)])
        recorder = EventRecorder()
        # Only one key can be `Sly`: two of them compare equal, and the dict would merge them.
        sly = rng.choice([True, False])
        declared: dict[str, Group] = {
            (Sly(name) if sly and index == 0 else name): Group(concurrency=1)
            for index, name in enumerate(names)
        }
        async with GroupedRateController(
            groups=declared,
            default_group=None if default is None else rng.choice([default, Sly(default)]),
        ) as controller:
            controller.subscribe(recorder)
            assert list(controller.snapshot().groups) == names, seed
            assert all(type(name) is str for name in controller.snapshot().groups), seed
            for number in range(20):
                try:
                    await _static_call(controller, recorder, rng, names, default)
                except AssertionError as failed:
                    raise AssertionError(f"seed {seed}, call {number}: {failed}") from failed
            await settle()
        groups = controller.snapshot().groups.values()
        assert all((g.in_flight, g.queued) == (0, 0) for g in groups), seed


class DynamicWorld:
    """A dynamic controller whose `configure_group` fails in every way it can."""

    def __init__(self, seed: int) -> None:
        self.rng = rng = random.Random(seed)
        self.clock = ManualClock()
        self.limit = rng.randint(1, 3)
        self.failing: set[str] = set()
        self.recorder = EventRecorder()

    def configure(self, key: str) -> Any:
        assert type(key) is str, f"configure_group got a {type(key).__name__}"
        kind = self.rng.choice(["ok", "ok", "ok", "raise", "junk", "none", "coroutine"])
        if kind == "ok":
            return GroupConfig.rate(1, max_queued=2)
        self.failing.add(key)
        if kind == "raise":
            raise ResolverError("no config")
        if kind == "junk":
            return {"limit": 1}
        return _later() if kind == "coroutine" else None

    async def call(self, controller: DynamicGroupController) -> None:
        rng = self.rng
        value = odd_value(rng)
        name = plain(value)
        how = rng.choice(["run", "wrap", "slot"])
        raises = rng.random() < 0.1 and how == "wrap"
        got: object = None
        error: BaseException | None = None
        self.failing.clear()
        try:
            got = await _submit(controller, how, value, raises)
        except Exception as caught:
            error = caught
        if inspect.iscoroutine(value):
            value.close()  # a coroutine nobody awaited
        if error is not None and name and len(name) > 3:
            assert name not in str(error), (how, str(error))
        if how == "wrap" and (raises or not name):
            assert isinstance(error, GroupResolutionError), (value, error)
            assert error.__cause__ is not None
        elif name is None:
            assert isinstance(error, TypeError), (how, value, error)
        elif not name:
            assert isinstance(error, GroupResolutionError), (how, value, error)
        elif error is None:
            assert type(got) is str and got == name, (how, value, got)
        else:
            assert isinstance(error, LimitfulError), (how, value, error)
            if isinstance(error, GroupResolutionError):
                assert name in self.failing and error.group == name, (name, error)


@pytest.mark.parametrize("batch", range(3))
async def test_dynamic_keys_of_odd_values_and_failing_configuration(batch: int) -> None:
    for seed in range(batch * SEEDS // 3, (batch + 1) * SEEDS // 3):
        world = DynamicWorld(seed)
        clock = world.clock
        async with DynamicGroupController(
            configure_group=world.configure,
            idle_time_to_live=5,
            max_active_groups=world.limit,
            clock=clock,
        ) as controller:
            controller.subscribe(world.recorder)
            for number in range(30):
                try:
                    await world.call(controller)
                except AssertionError as failed:
                    raise AssertionError(f"seed {seed}, call {number}: {failed}") from failed
                if world.rng.random() < 0.2:
                    await clock.advance(world.rng.choice([1, 5, 11]))
                assert controller.snapshot().active_groups <= world.limit, seed
        assert controller.snapshot().active_groups == 0, seed
        assert clock.pending_timers == 0, seed
        assert all(type(e.group) is str for e in world.recorder.of_type(GroupCreated)), seed
        assert all(e.group is not None for e in world.recorder.of_type(JobStarted)), seed


def _odd_number(rng: random.Random) -> object:
    return rng.choice(
        [
            1,
            2,
            5,
            0,
            -1,
            True,
            False,
            None,
            1.0,
            1.5,
            "1",
            float("nan"),
            float("inf"),
            -0.0,
            1e-7,
            1e-6,
            1e-5,
            0.001,
            10**6,
            10**12,
            1e12,
        ]
    )


def _always(config: GroupConfig) -> Callable[[str], GroupConfig]:
    return lambda key: config


def _maybe(rng: random.Random, default: object) -> object:
    """Mostly the sensible value, sometimes a hostile one."""
    return default if rng.random() < 0.8 else _odd_number(rng)


@pytest.mark.parametrize("batch", range(3))
async def test_fuzzed_group_configuration_is_refused_or_works(batch: int) -> None:
    """A configuration is refused where it is built, with `TypeError` or `ValueError`, or
    the group it makes takes a job, counts it and closes."""
    for seed in range(batch * SEEDS // 3, (batch + 1) * SEEDS // 3):
        rng = random.Random(seed)

        maybe = functools.partial(_maybe, rng)

        options: dict[str, Any] = {
            "max_queued": maybe(2),
            "overflow": maybe(rng.choice([Reject(), Wait(max_waiting=1)])),
            "pre_admission_timeout": maybe(None),
            "queue_wait_timeout": maybe(None),
            "execution_timeout": maybe(None),
        }
        kind = rng.choice(["static", "rate", "throughput"])
        clock = ManualClock()
        try:
            if kind == "static":
                group = Group(concurrency=maybe(1), **options)  # type: ignore[arg-type]
                controller: Any = GroupedRateController(groups={"g": group}, clock=clock)
            else:
                if kind == "rate":
                    config = GroupConfig.rate(maybe(1), **options)  # type: ignore[arg-type]
                else:
                    strategy = rng.choice(
                        [FixedWindow(), SlidingWindow(), TokenBucket(capacity=2), None]
                    )
                    config = GroupConfig.throughput(
                        maybe(2),  # type: ignore[arg-type]
                        maybe(1),  # type: ignore[arg-type]
                        strategy=strategy,  # type: ignore[arg-type]
                        minimum_start_spacing=maybe(None),  # type: ignore[arg-type]
                        smooth=maybe(False),  # type: ignore[arg-type]
                        **options,
                    )
                controller = DynamicGroupController(
                    configure_group=_always(config),
                    idle_time_to_live=1,
                    max_active_groups=1,
                    clock=clock,
                )
        except (TypeError, ValueError):
            continue
        calls = [asyncio.create_task(controller.run(where, group="g")) for _ in range(3)]
        await settle()
        closer = asyncio.create_task(controller.aclose(mode="cancel-pending"))
        await settle()
        assert closer.done(), (seed, kind, options)
        await closer
        outcomes = await asyncio.gather(*calls, return_exceptions=True)
        assert all(o == "g" or isinstance(o, LimitfulError) for o in outcomes), (
            seed,
            kind,
            outcomes,
        )
        assert clock.pending_timers == 0, (seed, kind)
