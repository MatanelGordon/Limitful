"""Validating the constructor arguments into `Settings`."""

import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import timedelta
from functools import partial
from typing import Any, Generic, Literal, TypedDict, TypeVar, cast

from .._options import Overflow, Reject, UnboundedWait, Wait, require_int
from .._protocols import Controller
from .._time import Clock, duration_seconds, optional_seconds
from ._core import Settings
from ._correlate import Mismatch
from ._values import Compensation

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type
T = TypeVar("T")

Duration = float | timedelta
OverMax = Literal["reject", "run-alone"]
BatchResult = Awaitable[Sequence[object]] | Awaitable[Mapping[Any, object]]


class BatchOptions(TypedDict, Generic[I, T], total=False):
    """The optional arguments both accumulators share."""

    mismatch: Mismatch
    max_concurrent_batches: int | None
    overflow: Overflow
    pre_admission_timeout: Duration | None
    queue_wait_timeout: Duration | None
    item_execution_timeout: Duration | None
    batch_execution_timeout: Duration | None
    compensate: Callable[[Compensation[I, T]], Awaitable[None]] | None
    controller: Controller | None
    clock: Clock | None
    name: str | None


def _require_callable(value: object, name: str) -> None:
    if not callable(value):
        raise TypeError(f"{name} must be a function, got {type(value).__name__}")


def _require_plain(value: object, name: str) -> None:
    _require_callable(value, name)
    if inspect.iscoroutinefunction(value):
        raise TypeError(f"{name} must be a plain function, not an async one")


def _task_name(batch: object) -> str:
    while isinstance(batch, partial):
        batch = batch.func
    name = getattr(batch, "__name__", None)
    return name if isinstance(name, str) else type(batch).__name__


def build_settings(
    batch: Callable[[Any], Awaitable[object]],
    *,
    accumulation_interval: Duration,
    max_queued: int,
    key: Callable[[Any], object] | None,
    mismatch: Mismatch,
    max_concurrent_batches: int | None,
    overflow: Overflow,
    pre_admission_timeout: Duration | None,
    queue_wait_timeout: Duration | None,
    item_execution_timeout: Duration | None,
    batch_execution_timeout: Duration | None,
    compensate: Callable[[Any], Awaitable[None]] | None,
    controller: Controller | None,
    weigh: Callable[[Any], int] | None,
    over_max: OverMax | None,
) -> Settings:
    """Check every argument and say which one is wrong."""
    _require_callable(batch, "batch")
    if key is not None:
        _require_plain(key, "key")
    if compensate is not None:
        _require_callable(compensate, "compensate")
    if controller is not None and not callable(getattr(controller, "run", None)):
        raise TypeError(f"controller must have a run method, got {type(controller).__name__}")
    if mismatch not in ("fail-batch", "fail-missing"):
        raise ValueError(f"mismatch must be 'fail-batch' or 'fail-missing', got {mismatch!r}")
    if key is not None and mismatch != "fail-batch":
        # D-181 defines no keyed leniency; ignoring the option would mislead.
        raise ValueError("mismatch='fail-missing' applies to positional results, not with key=")
    if not isinstance(cast("object", overflow), (Reject, Wait, UnboundedWait)):
        raise TypeError(
            f"overflow must be Reject, Wait or UnboundedWait, got {type(overflow).__name__}"
        )
    slots = 1
    if max_concurrent_batches is not None:
        slots = require_int(max_concurrent_batches, "max_concurrent_batches", minimum=1)
    return Settings(
        batch=batch,
        task_name=_task_name(batch),
        key=key,
        weigh=weigh,
        run_alone=over_max == "run-alone",
        mismatch=mismatch,
        interval=duration_seconds(accumulation_interval, "accumulation_interval"),
        max_queued=require_int(max_queued, "max_queued", minimum=1),
        slots=slots,
        overflow=overflow,
        pre_admission_timeout=optional_seconds(pre_admission_timeout, "pre_admission_timeout"),
        queue_wait_timeout=optional_seconds(queue_wait_timeout, "queue_wait_timeout"),
        item_execution_timeout=optional_seconds(item_execution_timeout, "item_execution_timeout"),
        batch_execution_timeout=optional_seconds(
            batch_execution_timeout, "batch_execution_timeout"
        ),
        compensate=compensate,
        controller=controller,
    )


def check_weighting(weight: Callable[[Any], int], max_batch_weight: int, over_max: OverMax) -> None:
    """Check the arguments only the weighted accumulator has."""
    _require_plain(weight, "weight")
    require_int(max_batch_weight, "max_batch_weight", minimum=1)
    if over_max not in ("reject", "run-alone"):
        raise ValueError(f"over_max must be 'reject' or 'run-alone', got {over_max!r}")
