"""The exception hierarchy of the whole v1 surface."""

import copy
import pickle
import warnings
from collections.abc import Callable

import pytest

from limitful import (
    AlreadyQueuedError,
    ContractViolationError,
    ControllerClosedError,
    DeadlineUnreachableError,
    Err,
    GroupCapacityReachedError,
    GroupResolutionError,
    InvalidJobOptionsError,
    JobCancelledError,
    LimitfulError,
    LimitfulWarning,
    OverweightItemError,
    QueueFullError,
    RateController,
    RejectedError,
    RetryExhaustedError,
    TaskFailedError,
    TimedOutError,
    UnmatchedGroupError,
    WaitingRoomFullError,
    capture,
)
from limitful._errors import describe

FACTORIES: list[Callable[[], LimitfulError]] = [
    lambda: LimitfulError(source="s", job_id="j"),
    lambda: RejectedError(source="s", job_id="j"),
    lambda: QueueFullError(source="s", job_id="j"),
    lambda: WaitingRoomFullError(source="s", job_id="j"),
    lambda: DeadlineUnreachableError(source="s", job_id="j"),
    lambda: ControllerClosedError(source="s", job_id="j"),
    lambda: GroupCapacityReachedError(source="s", job_id="j"),
    lambda: ContractViolationError(source="s", job_id="j"),
    lambda: AlreadyQueuedError(("tenant", 7), source="s", job_id="j"),
    lambda: UnmatchedGroupError("gold", source="s", job_id="j"),
    lambda: GroupResolutionError("gold", source="s", job_id="j"),
    lambda: OverweightItemError(9, 5, source="s", job_id="j"),
    lambda: TimedOutError("execution", source="s", job_id="j"),
    lambda: JobCancelledError("queued", source="s", job_id="j"),
    lambda: InvalidJobOptionsError("cost must be at least 1", source="s", job_id="j"),
    lambda: TaskFailedError(ValueError("boom"), source="s", job_id="j"),
]

REJECTIONS = (
    QueueFullError,
    WaitingRoomFullError,
    DeadlineUnreachableError,
    ControllerClosedError,
    GroupCapacityReachedError,
    AlreadyQueuedError,
    UnmatchedGroupError,
    OverweightItemError,
)


# ER-003 (helper only): every category is its own semantic library error.
def test_every_category_is_distinguishable() -> None:
    errors = [factory() for factory in FACTORIES]

    assert len({type(error) for error in errors}) == len(errors)
    assert all(isinstance(error, LimitfulError) for error in errors)
    assert all(isinstance(error, Exception) for error in errors)


# ER-003 (helper only): admission refusals share RejectedError and nothing else does.
def test_only_admission_refusals_are_rejections() -> None:
    for factory in FACTORIES:
        error = factory()
        assert isinstance(error, RejectedError) is (
            type(error) in REJECTIONS or type(error) is RejectedError
        )


def test_builtin_bases() -> None:
    assert issubclass(TimedOutError, TimeoutError)
    assert issubclass(InvalidJobOptionsError, ValueError)
    assert issubclass(RetryExhaustedError, ExceptionGroup)
    assert issubclass(LimitfulWarning, UserWarning)
    assert not issubclass(JobCancelledError, BaseExceptionGroup)
    assert not issubclass(GroupResolutionError, RejectedError)
    assert not issubclass(ContractViolationError, RejectedError)


@pytest.mark.parametrize("factory", FACTORIES)
def test_provenance_and_message(factory: Callable[[], LimitfulError]) -> None:
    error = factory()

    assert (error.source, error.job_id) == ("s", "j")
    assert "source='s'" in str(error)
    assert "job_id='j'" in str(error)
    assert str(error).split(" (")[0].strip()


def test_provenance_is_optional_and_left_out_of_the_message() -> None:
    error = QueueFullError()

    assert (error.source, error.job_id) == (None, None)
    assert str(error) == "the queue is full"


def test_a_custom_message_replaces_the_default() -> None:
    assert str(QueueFullError("nope")) == "nope"
    assert str(TimedOutError("queue-wait", message="late")) == "late"
    assert str(DeadlineUnreachableError("12 jobs ahead", source="api")) == (
        "12 jobs ahead (source='api')"
    )


def test_default_messages_name_the_fields() -> None:
    assert "('tenant', 7)" in str(AlreadyQueuedError(("tenant", 7)))
    assert "'gold'" in str(UnmatchedGroupError("gold"))
    assert "'gold'" in str(GroupResolutionError("gold"))
    assert "9" in str(OverweightItemError(9, 5)) and "5" in str(OverweightItemError(9, 5))
    assert "execution" in str(TimedOutError("execution"))
    assert "queued" in str(JobCancelledError("queued"))
    assert "cost must be at least 1" in str(InvalidJobOptionsError("cost must be at least 1"))
    assert "ValueError('boom')" in str(TaskFailedError(ValueError("boom")))


def test_fields_are_attributes() -> None:
    assert AlreadyQueuedError(key="k").key == "k"
    assert UnmatchedGroupError(group="g").group == "g"
    assert GroupResolutionError(group="g").group == "g"
    overweight = OverweightItemError(weight=9, max_batch_weight=5)
    assert (overweight.weight, overweight.max_batch_weight) == (9, 5)
    assert TimedOutError(stage="pre-admission").stage == "pre-admission"
    assert JobCancelledError(stage="executing").stage == "executing"
    assert InvalidJobOptionsError(reason="bad").reason == "bad"
    cause = ValueError("boom")
    failed = TaskFailedError(cause=cause)
    assert failed.cause is cause and failed.__cause__ is cause


def test_match_patterns_from_the_docs() -> None:
    def describe(error: LimitfulError) -> str:
        match error:
            case (
                RejectedError()
                | JobCancelledError()
                | TimedOutError(stage="pre-admission" | "queue-wait")
            ):
                return "never sent"
            case TaskFailedError(cause=LookupError() as cause):
                return f"declined {cause}"
            case TimedOutError(stage="execution") | TaskFailedError():
                return "unknown"
            case _:
                return "other"

    assert describe(QueueFullError()) == "never sent"
    assert describe(JobCancelledError("queued")) == "never sent"
    assert describe(TimedOutError("queue-wait")) == "never sent"
    assert describe(TaskFailedError(KeyError("sku"))) == "declined 'sku'"
    assert describe(TimedOutError("execution")) == "unknown"
    assert describe(TaskFailedError(ValueError())) == "unknown"
    assert describe(ContractViolationError()) == "other"


def test_positional_class_patterns() -> None:
    match TimedOutError("execution"):
        case TimedOutError("execution"):
            matched = True
        case _:
            matched = False

    assert matched


def test_timed_out_is_caught_as_a_builtin_timeout() -> None:
    with pytest.raises(TimeoutError):
        raise TimedOutError("execution")


@pytest.mark.parametrize("factory", FACTORIES)
@pytest.mark.parametrize(
    "clone",
    [
        lambda error: pickle.loads(pickle.dumps(error)),
        lambda error: copy.copy(error),
        lambda error: copy.deepcopy(error),
    ],
    ids=["pickle", "copy", "deepcopy"],
)
def test_errors_survive_pickling_and_copying(
    factory: Callable[[], LimitfulError], clone: Callable[[LimitfulError], LimitfulError]
) -> None:
    error = factory()
    error.add_note("seen once")

    other = clone(error)

    assert type(other) is type(error)
    assert str(other) == str(error)
    assert (other.source, other.job_id) == ("s", "j")
    assert other.__notes__ == ["seen once"]
    assert {key: repr(value) for key, value in vars(other).items()} == {
        key: repr(value) for key, value in vars(error).items()
    }


def test_an_unpickled_task_failure_keeps_its_cause_chain() -> None:
    other = pickle.loads(pickle.dumps(TaskFailedError(ValueError("boom"))))

    assert other.__cause__ is other.cause


def test_warning_is_emitted_as_a_user_warning() -> None:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        warnings.warn("nominal is not below the ceiling", LimitfulWarning, stacklevel=1)

    assert issubclass(caught[0].category, UserWarning)


def _exhausted() -> RetryExhaustedError:
    return RetryExhaustedError(
        "3 attempts failed",
        [ConnectionError("a"), TimeoutError("b"), ConnectionError("c")],
        source="retry",
        job_id="job-9",
    )


def test_retry_exhausted_is_an_exception_group() -> None:
    error = _exhausted()

    assert isinstance(error, ExceptionGroup)
    assert isinstance(error, LimitfulError)
    assert error.attempts == 3
    assert str(error.last) == "c"
    assert [str(exc) for exc in error.exceptions] == ["a", "b", "c"]
    assert error.message == "3 attempts failed"
    assert str(error).startswith("3 attempts failed (3 sub-exceptions)")
    assert (error.source, error.job_id) == ("retry", "job-9")


def test_retry_exhausted_supports_except_star() -> None:
    connects = timeouts = 0
    try:
        raise _exhausted()
    except* ConnectionError as group:
        assert isinstance(group, RetryExhaustedError)
        connects = len(group.exceptions)
    except* TimeoutError as group:
        timeouts = len(group.exceptions)

    assert (connects, timeouts) == (2, 1)


def test_retry_exhausted_split_keeps_type_and_totals() -> None:
    error = _exhausted()
    error.add_note("gave up")

    matched, rest = error.split(ConnectionError)

    assert isinstance(matched, RetryExhaustedError) and isinstance(rest, RetryExhaustedError)
    for part in (matched, rest):
        assert part.attempts == 3
        assert part.last is error.last
        assert (part.source, part.job_id) == ("retry", "job-9")
        assert part.__notes__ == ["gave up"]


def test_retry_exhausted_derive_keeps_the_type() -> None:
    derived = _exhausted().derive([ValueError("x")])

    assert type(derived) is RetryExhaustedError
    assert derived.attempts == 3
    assert [str(exc) for exc in derived.exceptions] == ["x"]


def test_retry_exhausted_attempts_and_last_can_be_stated() -> None:
    last = OSError("z")

    error = RetryExhaustedError("gave up", [ValueError()], attempts=5, last=last)

    assert (error.attempts, error.last) == (5, last)


def test_retry_exhausted_needs_at_least_one_error() -> None:
    with pytest.raises(ValueError):
        RetryExhaustedError("nothing", [])


@pytest.mark.parametrize(
    "clone",
    [
        lambda error: pickle.loads(pickle.dumps(error)),
        lambda error: copy.copy(error),
        lambda error: copy.deepcopy(error),
    ],
    ids=["pickle", "copy", "deepcopy"],
)
def test_retry_exhausted_survives_pickling_and_copying(
    clone: Callable[[RetryExhaustedError], RetryExhaustedError],
) -> None:
    error = _exhausted()
    error.add_note("seen once")

    other = clone(error)

    assert type(other) is RetryExhaustedError
    assert str(other) == str(error)
    assert (other.attempts, str(other.last)) == (3, "c")
    assert (other.source, other.job_id) == ("retry", "job-9")
    assert other.__notes__ == ["seen once"]


class _BrokenRepr:
    def __repr__(self) -> str:
        raise RuntimeError("repr")


class _BrokenName(str):
    def __repr__(self) -> str:
        raise RuntimeError("repr")


def test_describe_is_repr_while_that_works() -> None:
    assert describe("a") == "'a'"


def test_describe_falls_back_to_the_qualified_type_name() -> None:
    assert describe(_BrokenRepr()) == "_BrokenRepr"


def test_describe_lets_an_interrupt_through() -> None:
    class Interrupting:
        def __repr__(self) -> str:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        describe(Interrupting())


@pytest.mark.parametrize(
    "build",
    [
        lambda: AlreadyQueuedError(_BrokenRepr()),
        lambda: UnmatchedGroupError(_BrokenName("gold")),
        lambda: GroupResolutionError(_BrokenName("gold")),
        lambda: TaskFailedError(ValueError(_BrokenRepr())),
        lambda: QueueFullError(source=_BrokenName("s"), job_id=_BrokenName("j")),
    ],
    ids=["key", "unmatched-group", "failed-group", "cause-argument", "provenance"],
)
def test_a_message_survives_a_value_whose_repr_raises(
    build: Callable[[], LimitfulError],
) -> None:
    assert str(build())


class _ReprRaisesError(Exception):
    def __repr__(self) -> str:
        raise RuntimeError("repr")


class _HugeReprError(Exception):
    def __repr__(self) -> str:
        return "x" * 1_000_000


@pytest.mark.parametrize("cause", [_ReprRaisesError(), _HugeReprError()], ids=["raises", "huge"])
async def test_capture_survives_a_job_exception_with_a_hostile_repr(cause: Exception) -> None:
    async def job() -> None:
        raise cause

    async with RateController(1) as controller:
        outcome = await capture(controller.run(job))

    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is cause
    assert str(outcome.error).startswith("the job failed: ")
    assert len(str(outcome.error)) < 600
