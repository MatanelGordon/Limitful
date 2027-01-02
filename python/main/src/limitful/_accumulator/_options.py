"""Validating the constructor arguments into `Settings`."""

import inspect
import sys
import typing
import warnings
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import timedelta
from functools import partial
from pathlib import Path
from types import FrameType
from typing import Any, Generic, Literal, TypedDict, TypeVar, cast

from .._errors import LimitfulWarning
from .._options import Overflow, Reject, UnboundedWait, Wait, require_int
from .._protocols import Controller
from .._time import Clock, duration_seconds, optional_seconds
from ._core import Settings
from ._correlate import Mismatch
from ._values import Compensation

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type
T = TypeVar("T")

# The module of the two constructors, whose frames a warning must skip.
_PUBLIC = str(Path(__file__).with_name("_public.py"))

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


def _require_async(value: object, name: str) -> None:
    _require_callable(value, name)
    hook = value
    while isinstance(hook, partial):
        hook = cast("partial[object]", hook).func
    # An object is as async as its class's `__call__`.
    call = getattr(type(hook), "__call__", None)  # noqa: B004  # not a test of callability
    if not (inspect.iscoroutinefunction(hook) or inspect.iscoroutinefunction(call)):
        raise TypeError(f"{name} must be an async function, got {_task_name(value)}")


def _signature(run: Callable[..., object]) -> inspect.Signature:
    """The parameters of `run` itself, without evaluating its annotations."""
    # Not followed: a caller's `functools.wraps` wrapper may supply what it wraps needs.
    if sys.version_info >= (3, 14):
        # A name imported only for the type checker must not fail the read.
        import annotationlib

        return inspect.signature(
            run, follow_wrapped=False, annotation_format=annotationlib.Format.FORWARDREF
        )
    return inspect.signature(run, follow_wrapped=False)


def _require_borrowable(controller: object) -> None:
    """Refuse a controller whose `run` a batch cannot call as `run(fn)`."""
    kind = type(controller).__name__
    try:
        run = getattr(controller, "run", None)
    except Exception as error:
        raise TypeError(
            f"controller {kind}.run cannot be read ({error!r}): pass a controller whose run "
            "is a method"
        ) from error
    if not callable(run):
        raise TypeError(f"controller must have a run method, got {kind}")
    try:
        signature = _signature(run)
    except Exception:  # reading it can run the caller's code, annotations included
        return  # nothing to read, so nothing to refuse
    try:
        signature.bind(run)  # any one argument stands for `fn`
    except TypeError as error:
        raise TypeError(
            f"controller {kind}.run cannot be called as run(fn), which is how a batch is run "
            f"({error}): pass a RateController or ThroughputController, or a controller of "
            "your own whose run(fn) chooses the rest"
        ) from None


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
        _require_async(compensate, "compensate")
    if controller is not None:
        _require_borrowable(controller)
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


def warn_if_senseless(settings: Settings, max_batch_size: int | None) -> None:
    """Warn about a setup that runs but cannot do what it says (D-266's convention)."""
    if max_batch_size is not None and settings.max_queued < max_batch_size:
        _warn(
            f"max_queued ({settings.max_queued}) is below max_batch_size ({max_batch_size}), "
            f"so a batch can never fill: raise max_queued to at least {max_batch_size}"
        )
    waited = settings.queue_wait_timeout
    if waited is not None and waited <= settings.interval:
        _warn(
            f"queue_wait_timeout ({waited:g}s) is not longer than accumulation_interval "
            f"({settings.interval:g}s), so a batch that does not fill times out instead of "
            "running: raise queue_wait_timeout above accumulation_interval"
        )


def _warn(message: str) -> None:
    """Warn at the line that called the constructor."""
    # Counted, not fixed: `Class[I, T](...)` puts a frame of `typing` in between.
    internal = {__file__, typing.__file__, _PUBLIC}
    level = 1
    frame: FrameType | None = sys._getframe()  # pyright: ignore[reportPrivateUsage]
    while frame is not None and frame.f_code.co_filename in internal:
        frame = frame.f_back
        level += 1
    warnings.warn(message, LimitfulWarning, stacklevel=level)


def check_weighting(weight: Callable[[Any], int], max_batch_weight: int, over_max: OverMax) -> None:
    """Check the arguments only the weighted accumulator has."""
    _require_plain(weight, "weight")
    require_int(max_batch_weight, "max_batch_weight", minimum=1)
    if over_max not in ("reject", "run-alone"):
        raise ValueError(f"over_max must be 'reject' or 'run-alone', got {over_max!r}")
