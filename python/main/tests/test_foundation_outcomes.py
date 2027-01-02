"""`Ok`, `Err`, `capture`, and the mark on an exception that left a job."""

import asyncio
import copy
import functools
import gc
import pickle
import weakref
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import FrozenInstanceError, dataclass
from typing import Any, TypeVar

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
    Ok,
    OverweightItemError,
    QueueFullError,
    RejectedError,
    RetryExhaustedError,
    TaskFailedError,
    TimedOutError,
    UnmatchedGroupError,
    WaitingRoomFullError,
    capture,
)
from limitful._outcomes import (
    _captures,
    adopt_job_failure,
    is_job_failure,
    mark_job_failure,
    outcome_copy,
)
from limitful.testing import settle

T = TypeVar("T")


async def _returns(value: T) -> T:
    await asyncio.sleep(0)
    return value


async def _raises(error: BaseException) -> int:
    await asyncio.sleep(0)
    raise error


async def _submit(
    job: Callable[[], Awaitable[T]], *, source: str = "api", job_id: str = "job-1"
) -> T:
    """What a controller does around a user function, as far as `capture` can tell."""
    try:
        return await job()
    except Exception as error:
        mark_job_failure(error, source=source, job_id=job_id)
        raise


# ER-001: the value form of an outcome is Ok or Err.
async def test_capture_returns_ok_with_the_value() -> None:
    outcome = await capture(_returns(3))

    match outcome:
        case Ok(value=value):
            assert value == 3
        case Err():
            pytest.fail("expected Ok")
    assert outcome == Ok(3)


# ER-001: a library outcome of the awaited submission is Err as it is.
async def test_capture_returns_library_errors_unwrapped() -> None:
    error = QueueFullError(source="api")

    outcome = await capture(_raises(error))

    assert isinstance(outcome, Err)
    assert outcome.error is error


# ER-004 (helper only): a user-function failure is wrapped as a task-failed library error.
async def test_capture_wraps_a_job_failure() -> None:
    cause = ValueError("boom")

    outcome = await capture(_submit(lambda: _raises(cause), source="api", job_id="job-7"))

    match outcome:
        case Err(error=TaskFailedError() as error):
            # ER-005: the original failure is the cause.
            assert error.cause is cause
            assert error.__cause__ is cause
            assert (error.source, error.job_id) == ("api", "job-7")
        case _:
            pytest.fail(f"unexpected {outcome!r}")


# ER-004 (helper only): a nested controller's rejection raised inside the job is the job's failure.
async def test_capture_wraps_a_library_error_raised_inside_the_job() -> None:
    nested = QueueFullError(source="fx")

    outcome = await capture(_submit(lambda: _raises(nested), source="pricing"))

    match outcome:
        case Err(error=TaskFailedError(cause=QueueFullError() as dependency)):
            assert dependency is nested
            assert dependency.source == "fx"
        case _:
            pytest.fail(f"unexpected {outcome!r}")


async def test_the_outermost_submission_wins_the_attribution() -> None:
    async def outer() -> object:
        return await _submit(lambda: _raises(ValueError()), source="inner", job_id="job-1")

    outcome = await capture(_submit(outer, source="outer", job_id="job-2"))

    assert isinstance(outcome, Err)
    assert (outcome.error.source, outcome.error.job_id) == ("outer", "job-2")


async def test_the_mark_survives_a_task_boundary() -> None:
    task = asyncio.create_task(_submit(lambda: _raises(QueueFullError())))

    outcome = await capture(task)

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)


async def test_capture_lets_other_errors_propagate() -> None:
    # A programming error at the call is neither a job failure nor a library outcome.
    with pytest.raises(TypeError, match="not a function"):
        await capture(_raises(TypeError("not a function")))


async def test_capture_lets_non_exception_failures_propagate() -> None:
    class Stop(BaseException):
        pass

    with pytest.raises(Stop):
        await capture(_raises(Stop()))


async def test_capture_never_catches_cancellation() -> None:
    gate = asyncio.Event()
    waiting = asyncio.create_task(capture(gate.wait()))
    await asyncio.sleep(0)

    waiting.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiting


async def test_capture_lets_a_job_raised_cancellation_propagate() -> None:
    with pytest.raises(asyncio.CancelledError):
        await capture(_submit(lambda: _raises(asyncio.CancelledError())))


# ER-002: raising a failed outcome needs an explicit unwrap.
async def test_err_unwrap_raises_what_a_plain_await_would() -> None:
    cause = ValueError("boom")
    failed = await capture(_submit(lambda: _raises(cause)))
    rejected = await capture(_raises(QueueFullError()))
    assert isinstance(failed, Err) and isinstance(rejected, Err)

    with pytest.raises(ValueError) as original:
        failed.unwrap()
    with pytest.raises(QueueFullError) as library:
        rejected.unwrap()

    assert original.value is cause
    assert library.value is rejected.error


def test_ok_unwraps_to_the_value() -> None:
    assert Ok("v").unwrap() == "v"


def test_outcomes_are_frozen_values() -> None:
    with pytest.raises(FrozenInstanceError):
        Ok(1).value = 2  # type: ignore[misc]  # proving it is frozen
    with pytest.raises(FrozenInstanceError):
        Err(QueueFullError()).error = TimedOutError("execution")  # type: ignore[misc]  # frozen


def test_err_matches_with_nested_patterns() -> None:
    match Err(JobCancelledError("queued")):
        case Err(error=JobCancelledError(stage="queued")):
            matched = True
        case _:
            matched = False

    assert matched


async def test_marking_does_not_change_what_the_caller_sees() -> None:
    error = ValueError("boom")
    before = (str(error), repr(error), error.args, error.__cause__, error.__context__)

    mark_job_failure(error, source="api", job_id="job-1")

    assert (str(error), repr(error), error.args, error.__cause__, error.__context__) == before
    assert str(pickle.loads(pickle.dumps(error))) == "boom"


async def test_marking_works_on_an_exception_that_forbids_assignment() -> None:
    @dataclass(frozen=True)
    class FrozenError(Exception):
        code: int

    error = FrozenError(5)

    outcome = await capture(_submit(lambda: _raises(error)))

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is error


async def test_an_unmarked_library_error_is_not_wrapped_by_name() -> None:
    class TaskLookalikeError(LimitfulError):
        pass

    outcome = await capture(_raises(TaskLookalikeError()))

    assert isinstance(outcome, Err)
    assert type(outcome.error) is TaskLookalikeError


def _subclasses(root: type[LimitfulError]) -> set[type[LimitfulError]]:
    found = {root}
    for child in root.__subclasses__():
        if child.__module__ == "limitful._errors":
            found |= _subclasses(child)
    return found


SHARED_OUTCOMES: list[LimitfulError] = [
    LimitfulError("m", source="s", job_id="j"),
    RejectedError(source="s", job_id="j"),
    QueueFullError(source="s", job_id="j"),
    WaitingRoomFullError(source="s", job_id="j"),
    DeadlineUnreachableError("12 ahead", source="s", job_id="j"),
    ControllerClosedError(source="s", job_id="j"),
    GroupCapacityReachedError(source="s", job_id="j"),
    ContractViolationError(source="s", job_id="j"),
    AlreadyQueuedError(("k", 1), source="s", job_id="j"),
    UnmatchedGroupError("gold", source="s", job_id="j"),
    GroupResolutionError("gold", source="s", job_id="j"),
    OverweightItemError(9, 5, source="s", job_id="j"),
    TimedOutError("queue-wait", source="s", job_id="j"),
    JobCancelledError("executing", source="s", job_id="j"),
    InvalidJobOptionsError("bad", source="s", job_id="j"),
    TaskFailedError(ValueError("boom"), source="s", job_id="j"),
    RetryExhaustedError("gave up", [OSError("a"), OSError("b")], source="s", job_id="j"),
]


def test_the_copy_cases_cover_every_library_error() -> None:
    assert {type(error) for error in SHARED_OUTCOMES} == _subclasses(LimitfulError)


def _fields(error: LimitfulError) -> dict[str, str]:
    return {
        name: repr(value) for name, value in vars(error).items() if name != "_limitful_job_failure"
    }


@pytest.mark.parametrize("original", SHARED_OUTCOMES, ids=lambda error: type(error).__name__)
async def test_outcome_copy_is_a_new_unmarked_instance(original: LimitfulError) -> None:
    error = copy.copy(original)
    cause = error.__cause__ = LookupError("resolver")
    error.add_note("first")
    # One caller's outer controller has already marked the shared object.
    mark_job_failure(error, source="outer", job_id="job-1")

    clone = outcome_copy(error)

    assert clone is not error
    assert type(clone) is type(error)
    assert (str(clone), clone.args[0]) == (str(error), error.args[0])
    assert (clone.source, clone.job_id) == ("s", "j")
    assert _fields(clone) == _fields(error)
    assert clone.__cause__ is cause
    assert clone.__traceback__ is None
    outcome = await capture(_raises(clone))
    assert isinstance(outcome, Err) and outcome.error is clone
    clone.add_note("only on the copy")
    assert error.__notes__ == ["first"]


def test_outcome_copy_keeps_the_absence_of_a_cause() -> None:
    clone = outcome_copy(QueueFullError())

    assert clone.__cause__ is None
    assert clone.__suppress_context__ is False


async def test_marking_a_copy_leaves_the_original_unmarked() -> None:
    error = JobCancelledError("queued")

    mark_job_failure(outcome_copy(error), source="outer", job_id="job-1")

    outcome = await capture(_raises(error))
    assert isinstance(outcome, Err) and outcome.error is error


def _origin(outcome: object) -> tuple[str | None, str | None]:
    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    return outcome.error.source, outcome.error.job_id


# One failed batch reaching several callers: every stamp lands before any capture reads.
async def test_each_task_reads_its_own_stamp_of_a_shared_exception() -> None:
    shared = ValueError("batch failed")
    all_marked = asyncio.Event()

    async def submit(job_id: str) -> None:
        mark_job_failure(shared, source="acc", job_id=job_id)
        try:
            raise shared
        finally:
            await all_marked.wait()  # unwinding that suspends, as a cleanup can

    callers = [asyncio.create_task(capture(submit(f"job-{n}"))) for n in range(3)]
    await asyncio.sleep(0)
    all_marked.set()

    outcomes = await asyncio.gather(*callers)

    assert [_origin(outcome) for outcome in outcomes] == [
        ("acc", "job-0"),
        ("acc", "job-1"),
        ("acc", "job-2"),
    ]


async def _failed_submission(
    error: Exception, source: str, job_id: str | None
) -> "asyncio.Task[None]":
    async def submit() -> None:
        mark_job_failure(error, source=source, job_id=job_id)
        raise error

    task = asyncio.create_task(submit())
    await asyncio.wait((task,))
    task.exception()  # retrieved, so a test that drops the task logs nothing
    return task


async def test_an_id_is_dropped_when_it_cannot_be_told_apart() -> None:
    shared = ValueError()
    first = await _failed_submission(shared, "acc", "job-1")
    await _failed_submission(shared, "acc", "job-2")

    assert first.done()
    # This reader stamped nothing, and "job-2" may well be someone else's.
    assert _origin(await capture(_raises(shared))) == ("acc", None)


async def test_one_job_id_seen_by_several_callers_stays() -> None:
    shared = ValueError()
    first = await _failed_submission(shared, "api", "job-1")
    await _failed_submission(shared, "api", "job-1")

    assert _origin(await capture(first)) == ("api", "job-1")


async def test_another_source_does_not_make_the_id_ambiguous() -> None:
    shared = ValueError()
    await _failed_submission(shared, "inner", "job-1")
    outer = await _failed_submission(shared, "outer", "job-9")

    assert _origin(await capture(outer)) == ("outer", "job-9")


async def test_the_capturing_tasks_own_stamp_beats_a_later_one() -> None:
    shared = ValueError()

    async def submit() -> None:
        mark_job_failure(shared, source="acc", job_id="mine")
        await _failed_submission(shared, "acc", "theirs")
        raise shared

    assert _origin(await capture(submit())) == ("acc", "mine")


def test_marking_outside_an_event_loop() -> None:
    error = ValueError()

    mark_job_failure(error, source="sync", job_id="job-1")

    async def read() -> None:
        assert _origin(await capture(_raises(error))) == ("sync", "job-1")

    asyncio.run(read())


async def test_a_mark_keeps_no_task_alive() -> None:
    shared = ValueError()
    task = await _failed_submission(shared, "acc", "job-1")
    task.exception()
    alive = weakref.ref(task)
    # The traceback holds the task's frames, which is not the mark's doing.
    shared.__traceback__ = None

    del task
    gc.collect()

    assert alive() is None


@pytest.mark.parametrize(
    "clone",
    [lambda error: pickle.loads(pickle.dumps(error)), lambda error: copy.deepcopy(error)],
    ids=["pickle", "deepcopy"],
)
async def test_a_marked_exception_still_pickles_with_its_provenance(
    clone: Callable[[Exception], Exception],
) -> None:
    shared = ValueError("boom")
    await _failed_submission(shared, "acc", "job-1")
    await _failed_submission(shared, "acc", "job-2")

    other = clone(shared)

    assert str(other) == "boom"
    assert _origin(await capture(_raises(other))) == ("acc", None)


def test_a_job_failure_can_be_recognized() -> None:
    error = ValueError()
    assert not is_job_failure(error)

    mark_job_failure(error, source="api", job_id="job-1")

    assert is_job_failure(error)
    assert is_job_failure(copy.deepcopy(error))


def test_a_library_outcome_and_its_copy_are_not_job_failures() -> None:
    error = QueueFullError()
    assert not is_job_failure(error)

    mark_job_failure(error, source="outer", job_id=None)

    assert is_job_failure(error)
    assert not is_job_failure(outcome_copy(error))


async def _leave(error: Exception, source: str, job_id: str | None) -> None:
    mark_job_failure(error, source=source, job_id=job_id)
    raise error


async def test_a_stamp_is_read_once_so_it_cannot_beat_a_newer_one() -> None:
    cached = ValueError("cached")

    first = await capture(_leave(cached, "first", "j1"))
    child = asyncio.create_task(_leave(cached, "second", "j2"))
    await asyncio.wait((child,))
    second = await capture(child)

    assert _origin(first) == ("first", "j1")
    assert _origin(second) == ("second", "j2")


async def test_a_second_capture_in_the_same_task_follows_the_last_stamp_rule() -> None:
    shared = ValueError()
    await _failed_submission(shared, "acc", "theirs")

    first = await capture(_leave(shared, "acc", "mine"))
    second = await capture(_raises(shared))

    assert _origin(first) == ("acc", "mine")
    assert _origin(second) == ("acc", None)


async def test_a_cached_exception_raised_by_ordinary_code_stays_a_task_failure() -> None:
    cached = ValueError("cached")
    await capture(_leave(cached, "acc", "j1"))

    assert _origin(await capture(_raises(cached))) == ("acc", "j1")


async def _run_in_helper_task(
    submit: Callable[[], Coroutine[Any, Any, None]], gate: asyncio.Event
) -> None:
    """What a wrapper like retry does: the user's function runs in a task of its own."""
    helper = asyncio.create_task(submit())
    await asyncio.wait((helper,))
    await gate.wait()  # every helper has stamped before any caller goes on
    error = helper.exception()
    assert isinstance(error, Exception)
    adopt_job_failure(error, helper)
    raise error


async def _capture_all(
    shared: Exception, stamps: list[tuple[str, str]]
) -> list[tuple[str | None, str | None]]:
    gate = asyncio.Event()
    callers = [
        asyncio.create_task(
            capture(_run_in_helper_task(functools.partial(_leave, shared, *stamp), gate))
        )
        for stamp in stamps
    ]
    await settle()
    gate.set()
    return [_origin(outcome) for outcome in await asyncio.gather(*callers)]


async def test_callers_of_helper_tasks_keep_their_own_job_ids() -> None:
    stamps = [("acc", "j0"), ("acc", "j1"), ("acc", "j2")]

    assert await _capture_all(ValueError("batch failed"), stamps) == stamps


async def test_callers_of_helper_tasks_keep_their_own_source() -> None:
    stamps = [("a", "ja"), ("b", "jb")]

    assert await _capture_all(ValueError("shared"), stamps) == stamps


async def test_the_adopted_stamp_is_the_last_one_for_a_reader_elsewhere() -> None:
    shared = ValueError()
    mine = await _failed_submission(shared, "mine", "j1")
    await _failed_submission(shared, "theirs", "j2")

    async def adopt() -> None:
        adopt_job_failure(shared, mine)
        raise shared

    wrapper = asyncio.create_task(adopt())
    await asyncio.wait((wrapper,))

    assert _origin(await capture(_raises(shared))) == ("mine", "j1")


@pytest.mark.parametrize("marked", [False, True], ids=["unmarked", "stamped-by-another"])
async def test_adopting_from_a_task_that_stamped_nothing_does_nothing(marked: bool) -> None:
    error = ValueError()
    if marked:
        await _failed_submission(error, "acc", "j1")
    idle = asyncio.create_task(asyncio.sleep(0))
    await idle

    adopt_job_failure(error, idle)

    assert is_job_failure(error) is marked


class BrokenReprError(Exception):
    def __repr__(self) -> str:
        raise RuntimeError("repr")


async def test_an_exception_whose_repr_raises_is_still_an_err() -> None:
    error = BrokenReprError()

    outcome = await capture(_leave(error, "api", "j1"))

    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is error
    assert "BrokenReprError" in str(outcome.error)


async def test_a_captured_task_answers_with_its_own_stamp() -> None:
    shared = ValueError()
    first = await _failed_submission(shared, "acc", "job-1")
    await _failed_submission(shared, "acc", "job-2")

    assert _origin(await capture(first)) == ("acc", "job-1")


async def _await_directly_and_catch(error: Exception, source: str, job_id: str) -> None:
    with pytest.raises(type(error)):
        await _leave(error, source, job_id)


async def test_a_newer_stamp_from_inside_the_call_beats_one_left_by_a_plain_await() -> None:
    cached = ValueError("cached")
    await _await_directly_and_catch(cached, "first", "j1")

    async def through_a_child() -> None:
        await asyncio.create_task(_leave(cached, "second", "j2"))

    assert _origin(await capture(through_a_child())) == ("second", "j2")


async def test_a_finished_child_beats_a_stamp_left_by_a_plain_await() -> None:
    cached = ValueError("cached")
    await _await_directly_and_catch(cached, "first", "j1")
    child = asyncio.create_task(_leave(cached, "second", "j2"))
    await asyncio.wait((child,))

    assert _origin(await capture(child)) == ("second", "j2")


async def test_another_callers_newer_stamp_does_not_replace_my_own() -> None:
    shared = ValueError()
    await _await_directly_and_catch(shared, "a", "ja")
    await _failed_submission(shared, "b", "jb")

    assert _origin(await capture(_raises(shared))) == ("a", "ja")


async def test_an_old_child_behind_a_wrapper_leaves_the_earlier_job() -> None:
    # One of the two cases left, both stated in `capture`'s docstring.
    cached = ValueError("cached")
    await _await_directly_and_catch(cached, "first", "j1")
    child = asyncio.create_task(_leave(cached, "second", "j2"))
    await asyncio.wait((child,))

    async def wrapper() -> None:
        await child

    assert _origin(await capture(wrapper())) == ("first", "j1")


async def test_the_record_of_surrounding_captures_stays_small() -> None:
    depths: list[int] = []

    async def nest(levels: int) -> None:
        depths.append(len(_captures.get()))
        if levels:
            await capture(nest(levels - 1))

    await nest(30)

    assert max(depths) == 8
    assert _captures.get() == ()


async def test_a_plain_await_inside_the_same_call_leaves_the_earlier_job() -> None:
    # The other case stated in `capture`'s docstring.
    cached = ValueError("cached")

    async def catch_then_use_a_child() -> None:
        await _await_directly_and_catch(cached, "first", "j1")
        await asyncio.create_task(_leave(cached, "second", "j2"))

    assert _origin(await capture(catch_then_use_a_child())) == ("first", "j1")
