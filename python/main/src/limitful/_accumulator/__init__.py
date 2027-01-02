"""`AsyncAccumulator` and `WeightedAsyncAccumulator`.

Layers: `_core` (shared state and settling), `_running` (one batch from its slot
to its end), `_engine` (admission, forming, flush, shutdown), `_public` (the two
constructors). `_conclude` and `_correlate` decide what each caller receives.
"""

from ._public import AsyncAccumulator, WeightedAsyncAccumulator
from ._values import AccumulatorSnapshot, AffectedItem, Compensation, Totals

__all__ = [
    "AccumulatorSnapshot",
    "AffectedItem",
    "AsyncAccumulator",
    "Compensation",
    "Totals",
    "WeightedAsyncAccumulator",
]
