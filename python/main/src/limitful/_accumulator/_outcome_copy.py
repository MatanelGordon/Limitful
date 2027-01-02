"""One library-made outcome, a separate instance for each caller.

A stand-in with the name and meaning of `_outcomes.outcome_copy`, to be
replaced by it once the foundation that has it is merged.
"""

import copy
from typing import TypeVar

from .._errors import LimitfulError

E = TypeVar("E", bound=LimitfulError)


def outcome_copy(error: E) -> E:
    """A fresh, unmarked instance of `error`.

    Without it, one caller's outer controller would mark the shared object and
    every other caller's `capture` would report a false `TaskFailedError`.
    """
    duplicate = copy.copy(error)
    duplicate.__dict__.pop("_limitful_job_failure", None)
    duplicate.__cause__ = error.__cause__
    duplicate.__suppress_context__ = error.__suppress_context__
    return duplicate
