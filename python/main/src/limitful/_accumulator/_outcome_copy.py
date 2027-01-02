"""One library-made outcome, a separate instance for each caller."""

import copy
from typing import TypeVar

from .._errors import LimitfulError

E = TypeVar("E", bound=BaseException)


def outcome_copy(error: E) -> E:
    """A fresh, unmarked instance of a Limitful outcome.

    Without it, one caller's outer controller would mark the shared object and
    every other caller's `capture` would report a false `TaskFailedError`.
    Anything that is not a `LimitfulError` is returned as it is.
    """
    if not isinstance(error, LimitfulError):
        return error
    duplicate = copy.copy(error)
    duplicate.__dict__.pop("_limitful_job_failure", None)
    duplicate.__cause__ = error.__cause__
    duplicate.__suppress_context__ = error.__suppress_context__
    return duplicate
