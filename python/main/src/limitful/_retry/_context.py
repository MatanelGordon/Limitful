"""What `classify` and `backoff` are told about a failed attempt."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from random import Random

from .._events import OutcomeClass


@dataclass(frozen=True, slots=True)
class RetryContext:
    """One failed attempt: its number, its error, the time spent so far, and the random source."""

    attempt: int
    error: Exception
    elapsed: float
    random: Random


Backoff = Callable[[RetryContext], float | timedelta]
Classifier = Callable[[Exception, RetryContext], OutcomeClass]
