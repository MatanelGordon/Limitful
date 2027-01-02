"""The frozen values a probe hands out."""

from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class ProbeValue(Generic[T]):
    """The latest successful value, how old it is, and whether it is still fresh."""

    value: T
    is_fresh: bool
    sampled_at: float
    age: float
    generation: int


@dataclass(frozen=True, slots=True)
class ProbeSnapshot(Generic[T]):
    """A probe at one moment. `current` and `last_failure` hold your own objects."""

    current: ProbeValue[T] | None
    last_attempt_at: float | None
    last_failure: Exception | None
    consecutive_failures: int
    refreshing: bool
