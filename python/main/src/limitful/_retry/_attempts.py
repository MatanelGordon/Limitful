"""The attempt loop that the awaited path and the deferred queue share."""

import asyncio
from collections.abc import Awaitable, Callable
from random import Random
from typing import TYPE_CHECKING, TypeVar, cast

from .._errors import LimitfulError, RetryExhaustedError
from .._events import AttemptFailed, EventHub, Listener, OutcomeClass, RetryEvent

# TODO(lead): use the foundation's `is_job_failure` once it is merged.
from .._outcomes import (
    _JOB_FAILURE,  # pyright: ignore[reportPrivateUsage]  # the mark has no public reader
    mark_job_failure,
)
from .._time import Clock, duration_seconds
from ._attempt_task import NotAwaitableError, in_own_task
from ._classify import RETRYABLE, checked_class, default_class, is_terminal
from ._context import RetryContext

if TYPE_CHECKING:
    from ._policy import RetryPolicy

T = TypeVar("T")


def _add_note(error: BaseException, note: str) -> None:
    # `add_note` raises on a frozen dataclass exception; this works on both.
    existing: list[str] = getattr(error, "__notes__", [])
    object.__setattr__(error, "__notes__", [*existing, note])


def _describe(error: BaseException) -> str:
    # A broken `__repr__` must not replace the failure that is being reported.
    try:
        return repr(error)
    except Exception:
        return type(error).__name__


def _raise_if_cancelled(
    task: "asyncio.Task[object] | None", baseline: int, cause: BaseException | None = None
) -> None:
    # A hook may have asked for the cancellation, or a clock eaten it. What reaches
    # the function is handled where it is awaited. Requests older than this call are
    # the caller's own business.
    if task is not None and task.cancelling() > baseline:
        raise asyncio.CancelledError from cause


def is_marked(error: Exception) -> bool:
    """Whether a utility already recorded that `error` left one of its jobs."""
    return getattr(error, _JOB_FAILURE, None) is not None


def _mark_as_wrapper(error: Exception) -> None:
    # A wrapper, not a submission: an inner utility's mark and a Limitful outcome stay.
    if not isinstance(error, LimitfulError) and not is_marked(error):
        mark_job_failure(error, source="retry", job_id=None)


class _Attempts:
    """The failures of one call, and what follows each of them."""

    def __init__(
        self,
        policy: "RetryPolicy",
        *,
        clock: Clock,
        source: str,
        job_id: str | None,
        hub: EventHub | None,
        stopping: Callable[[], Exception | None] | None,
        mark: Callable[[Exception], None],
    ) -> None:
        self._mark = mark
        self._policy = policy
        self._clock = clock
        self._source = source
        self._job_id = job_id
        self._hub = hub
        self._stopping = stopping
        self._random: Random | None = policy.random
        self._started = clock.now()
        self.failures: list[Exception] = []

    def decide(self, error: Exception) -> float | RetryExhaustedError | None:
        """The delay before the next attempt, or the group to raise.

        `None` means that `error` itself is raised, unchanged.
        """
        self.failures.append(error)
        if is_terminal(error):
            self._unchanged(error)
            return None
        attempt = len(self.failures)
        verdict, context = self._classify(error, attempt)
        if verdict not in RETRYABLE:
            self._announce(attempt, error, verdict, None)
            self._unchanged(error)
            return None
        if attempt >= self._policy.attempts:
            self._announce(attempt, error, verdict, None)
            return self._exhausted()
        stopped = None if self._stopping is None else self._stopping()
        if stopped is not None:
            self._announce(attempt, error, verdict, None)
            raise stopped from error
        delay = self._delay(context or self._context(error, attempt))
        self._announce(attempt, error, verdict, delay)
        return delay

    def _classify(self, error: Exception, attempt: int) -> tuple[OutcomeClass, RetryContext | None]:
        if not isinstance(error, self._policy.on):
            return "ignore", None
        classify = self._policy.classify
        if classify is None:
            return default_class(error), None
        context = self._context(error, attempt)
        return checked_class(classify(error, context)), context

    def _context(self, error: Exception, attempt: int) -> RetryContext:
        if self._random is None:
            self._random = Random()
        return RetryContext(attempt, error, self._clock.now() - self._started, self._random)

    def _delay(self, context: RetryContext) -> float:
        backoff = self._policy.backoff
        if backoff is None:
            return duration_seconds(self._policy.delay, "delay", allow_zero=True)
        return duration_seconds(backoff(context), "the backoff result", allow_zero=True)

    def _announce(
        self, attempt: int, error: Exception, verdict: OutcomeClass, delay: float | None
    ) -> None:
        on_event = self._policy.on_event
        heard = self._hub is not None and self._hub.has_listeners
        if on_event is None and not heard:
            return
        event = AttemptFailed(self._source, self._clock.now(), attempt, error, verdict, delay)
        if on_event is not None:
            tell_hook(on_event, event)
        if self._hub is not None:
            self._hub.emit(event)

    def _unchanged(self, error: Exception) -> None:
        for number, earlier in enumerate(self.failures[:-1], start=1):
            _add_note(error, f"attempt {number} failed: {_describe(earlier)}")
        self._mark(error)

    def _exhausted(self) -> RetryExhaustedError:
        made = len(self.failures)
        for number, error in enumerate(self.failures, start=1):
            _add_note(error, f"attempt {number} of {self._policy.attempts}")
        return RetryExhaustedError(
            f"retry exhausted after {made} attempt{'' if made == 1 else 's'}",
            self.failures,
            source=self._source,
            job_id=self._job_id,
        )


def tell_hook(on_event: Callable[[RetryEvent], object], event: RetryEvent) -> None:
    """Call a policy's `on_event`, reporting what it raises to the loop."""
    # A hub of its own isolates the hook exactly as a subscriber is isolated, and
    # names the hook itself in the report. Only retry events are sent through it.
    hub = EventHub()
    hub.subscribe(cast("Listener", on_event))
    hub.emit(event)


async def run_attempts(
    policy: "RetryPolicy",
    call: Callable[[], Awaitable[T]],
    *,
    clock: Clock,
    source: str,
    name: str,
    job_id: str | None = None,
    wait: Callable[[float], Awaitable[None]],
    hub: EventHub | None = None,
    stopping: Callable[[], Exception | None] | None = None,
    mark: Callable[[Exception], None] = _mark_as_wrapper,
) -> T:
    """Call until it succeeds or `policy` gives up, each attempt in its own task.

    `name` labels those tasks. `wait` sleeps until a deadline on `clock`. `stopping` returns the error to end
    with when no further attempt may be scheduled. `mark` records the function's
    own failure before it is raised unchanged.
    """
    task = asyncio.current_task()
    baseline = 0 if task is None else task.cancelling()
    attempts = _Attempts(
        policy,
        clock=clock,
        source=source,
        job_id=job_id,
        hub=hub,
        stopping=stopping,
        mark=mark,
    )
    while True:
        try:
            return await in_own_task(call, f"{name}, attempt {len(attempts.failures) + 1}")
        except NotAwaitableError:
            raise  # a mistake in the calling code, not a failed attempt
        except Exception as error:
            then = attempts.decide(error)
            _raise_if_cancelled(task, baseline, error)
            if then is None:
                raise
            if isinstance(then, RetryExhaustedError):
                raise then from None
        await wait(clock.now() + then)
        _raise_if_cancelled(task, baseline)
