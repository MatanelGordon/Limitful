"""`AsyncAccumulator` and `WeightedAsyncAccumulator`: one engine, two closing rules."""

from collections.abc import Awaitable, Callable, Hashable, Mapping, Sequence
from typing import Any, Generic, Literal, TypeVar, Unpack, cast, overload

from .._options import DEFAULT_MAX_QUEUED, Overflow, Reject, require_int
from .._protocols import Controller
from .._time import Clock
from ._correlate import Mismatch
from ._engine import Engine
from ._forming import Forming
from ._options import (
    BatchOptions,
    Duration,
    OverMax,
    build_settings,
    check_weighting,
    warn_if_senseless,
)
from ._values import Compensation

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type
T = TypeVar("T")
K = TypeVar("K", bound=Hashable)

_REJECT = Reject()


class AsyncAccumulator(Engine[I], Generic[I, T]):
    """Collect single items into batches and call the batch function once per batch.

    The function returns one entry per item, in order, or a mapping by `key`;
    an `Exception` instance fails that item alone.
    """

    @overload
    def __init__(
        self,
        batch: Callable[[Sequence[I]], Awaitable[Sequence[T | Exception]]],
        /,
        *,
        max_batch_size: int,
        accumulation_interval: Duration,
        max_queued: int = DEFAULT_MAX_QUEUED,
        key: None = None,
        **options: Unpack[BatchOptions[I, T]],
    ) -> None: ...

    @overload
    def __init__(
        self,
        batch: Callable[[Sequence[I]], Awaitable[Mapping[K, T | Exception]]],
        /,
        *,
        max_batch_size: int,
        accumulation_interval: Duration,
        max_queued: int = DEFAULT_MAX_QUEUED,
        key: Callable[[I], K],
        **options: Unpack[BatchOptions[I, T]],
    ) -> None: ...

    def __init__(
        self,
        batch: Callable[[Any], Awaitable[object]],
        /,
        *,
        max_batch_size: int,
        accumulation_interval: Duration,
        max_queued: int = DEFAULT_MAX_QUEUED,
        key: Callable[[Any], object] | None = None,
        mismatch: Mismatch = "fail-batch",
        max_concurrent_batches: int | None = None,
        overflow: Overflow = _REJECT,
        pre_admission_timeout: Duration | None = None,
        queue_wait_timeout: Duration | None = None,
        item_execution_timeout: Duration | None = None,
        batch_execution_timeout: Duration | None = None,
        compensate: Callable[[Compensation[I, T]], Awaitable[None]] | None = None,
        controller: Controller | None = None,
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        size = require_int(max_batch_size, "max_batch_size", minimum=1)
        settings = build_settings(
            batch,
            accumulation_interval=accumulation_interval,
            max_queued=max_queued,
            key=key,
            mismatch=mismatch,
            max_concurrent_batches=max_concurrent_batches,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            item_execution_timeout=item_execution_timeout,
            batch_execution_timeout=batch_execution_timeout,
            compensate=compensate,
            controller=controller,
            weigh=None,
            over_max=None,
        )
        warn_if_senseless(settings, size)
        super().__init__(
            kind="accumulator",
            name=name,
            clock=clock,
            settings=settings,
            forming=Forming(max_size=size, max_weight=None),
        )

    async def submit(self, item: I, *, id: str | None = None) -> T:
        """Add `item` to a batch and return its own result, or raise its own failure.

        Cancelling the call removes a queued item. Once its batch runs, it releases
        only this caller: the batch is never cancelled by one item.
        """
        return cast("T", await self._submit(item, id))


class WeightedAsyncAccumulator(AsyncAccumulator[I, T]):
    """An `AsyncAccumulator` whose batches never exceed a total weight.

    `weight(item)` runs once, at submission. With `over_max="run-alone"`, an item
    heavier than the budget runs in a batch of its own.
    """

    @overload
    def __init__(
        self,
        batch: Callable[[Sequence[I]], Awaitable[Sequence[T | Exception]]],
        /,
        *,
        weight: Callable[[I], int],
        max_batch_weight: int,
        over_max: Literal["reject", "run-alone"],
        accumulation_interval: Duration,
        max_queued: int = DEFAULT_MAX_QUEUED,
        max_batch_size: int | None = None,
        key: None = None,
        **options: Unpack[BatchOptions[I, T]],
    ) -> None: ...

    @overload
    def __init__(
        self,
        batch: Callable[[Sequence[I]], Awaitable[Mapping[K, T | Exception]]],
        /,
        *,
        weight: Callable[[I], int],
        max_batch_weight: int,
        over_max: Literal["reject", "run-alone"],
        accumulation_interval: Duration,
        max_queued: int = DEFAULT_MAX_QUEUED,
        max_batch_size: int | None = None,
        key: Callable[[I], K],
        **options: Unpack[BatchOptions[I, T]],
    ) -> None: ...

    def __init__(
        self,
        batch: Callable[[Any], Awaitable[object]],
        /,
        *,
        weight: Callable[[I], int],
        max_batch_weight: int,
        over_max: OverMax,
        accumulation_interval: Duration,
        max_queued: int = DEFAULT_MAX_QUEUED,
        max_batch_size: int | None = None,
        key: Callable[[Any], object] | None = None,
        mismatch: Mismatch = "fail-batch",
        max_concurrent_batches: int | None = None,
        overflow: Overflow = _REJECT,
        pre_admission_timeout: Duration | None = None,
        queue_wait_timeout: Duration | None = None,
        item_execution_timeout: Duration | None = None,
        batch_execution_timeout: Duration | None = None,
        compensate: Callable[[Compensation[I, T]], Awaitable[None]] | None = None,
        controller: Controller | None = None,
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        check_weighting(weight, max_batch_weight, over_max)
        if max_batch_size is not None:
            require_int(max_batch_size, "max_batch_size", minimum=1)
        settings = build_settings(
            batch,
            accumulation_interval=accumulation_interval,
            max_queued=max_queued,
            key=key,
            mismatch=mismatch,
            max_concurrent_batches=max_concurrent_batches,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            item_execution_timeout=item_execution_timeout,
            batch_execution_timeout=batch_execution_timeout,
            compensate=compensate,
            controller=controller,
            weigh=weight,
            over_max=over_max,
        )
        warn_if_senseless(settings, max_batch_size)
        # Not AsyncAccumulator's constructor, whose signature requires a size bound.
        super(AsyncAccumulator, self).__init__(
            kind="weighted-accumulator",
            name=name,
            clock=clock,
            settings=settings,
            forming=Forming(max_size=max_batch_size, max_weight=max_batch_weight),
        )
