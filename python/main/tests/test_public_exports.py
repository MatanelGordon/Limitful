"""Every type a caller meets in a public signature or field can be imported."""

import inspect
import typing
from collections.abc import Iterator
from importlib import import_module

import pytest

import limitful

MODULES = ["limitful", "limitful.testing", "limitful.sync", "limitful.redis", "limitful.prometheus"]

NAMED = [
    "CancelStage",
    "CloseMode",
    "ControllerSnapshot",
    "DeferredSnapshot",
    "DeferredTotals",
    "JobOutcome",
    "JobTotals",
    "Listener",
    "Overflow",
    "Quota",
    "RejectionReason",
    "ResourceState",
    "Strategy",
    "SyncStatus",
    "TimeoutStage",
    "Totals",
]

# The return types of `.options`: no page names them, so they stay private.
UNNAMED_BY_THE_PAGES = {
    "DynamicGroupControllerOptions",
    "GroupedRateControllerOptions",
    "RateControllerOptions",
    "ThroughputControllerOptions",
}
# Passed between the library's own objects, never by a caller.
INTERNAL = {"RedisScope"}


@pytest.mark.parametrize("module", MODULES)
def test_every_name_in_all_imports(module: str) -> None:
    names = import_module(module).__all__
    namespace: dict[str, object] = {}

    exec(f"from {module} import *", namespace)  # noqa: S102

    assert set(names) <= set(namespace)
    assert len(set(names)) == len(names)


@pytest.mark.parametrize("name", NAMED)
def test_the_types_of_public_signatures_are_exported(name: str) -> None:
    assert name in limitful.__all__
    assert getattr(limitful, name) is not None


def _members(cls: type, exported: set[object]) -> Iterator[object]:
    """The class, its public methods and properties, and its own constructor."""
    yield cls
    for base in cls.__mro__:
        if not base.__module__.startswith("limitful"):
            continue
        for name, value in vars(base).items():
            # A private base's constructor is not something a caller calls.
            public = not name.startswith("_") or (name == "__init__" and base in exported)
            if not public:
                continue
            if isinstance(value, property):
                value = value.fget
            if isinstance(value, (classmethod, staticmethod)):
                value = value.__func__
            if inspect.isfunction(value):
                yield value


def _classes(hint: object) -> Iterator[type]:
    if isinstance(hint, list):
        for item in hint:
            yield from _classes(item)
        return
    if isinstance(hint, type):
        yield hint
    origin = typing.get_origin(hint)
    if origin is not None:
        yield from _classes(origin)
    for argument in typing.get_args(hint):
        yield from _classes(argument)


def test_every_library_class_in_a_public_annotation_is_exported() -> None:
    exported: set[object] = set()
    for module in map(import_module, MODULES):
        exported.update(getattr(module, name) for name in module.__all__)
    missing: dict[str, str] = {}
    for value in list(exported):
        if inspect.isclass(value):
            owners = list(_members(value, exported))
        elif inspect.isfunction(value):
            owners = [value]
        else:
            continue
        for owner in owners:
            for hint in typing.get_type_hints(owner).values():
                for cls in _classes(hint):
                    if (
                        cls.__module__.startswith("limitful")
                        and not cls.__name__.startswith("_")
                        and cls not in exported
                        and cls.__name__ not in UNNAMED_BY_THE_PAGES | INTERNAL
                    ):
                        missing[cls.__name__] = getattr(owner, "__qualname__", str(owner))

    assert missing == {}
