"""What `import limitful` gives a user."""

import inspect
from importlib import import_module, metadata

import limitful
import limitful.testing

FOUNDATION = {
    "AdaptivePolicyFailed",
    "AlreadyQueuedError",
    "AttemptFailed",
    "BatchFinished",
    "BatchStarted",
    "CallCoalesced",
    "Clock",
    "CompensationFailed",
    "ContractViolationError",
    "ControllerClosedError",
    "CreditsSpent",
    "DeadlineUnreachableError",
    "EffectiveLimitChanged",
    "Err",
    "FixedWindow",
    "GroupCapacityReached",
    "GroupCapacityReachedError",
    "GroupCreated",
    "GroupEvicted",
    "GroupResolutionError",
    "InvalidJobOptionsError",
    "ItemCarriedOver",
    "JobCancelledError",
    "JobFinished",
    "JobInfo",
    "JobOptions",
    "JobQueued",
    "JobRejected",
    "JobStarted",
    "LimitfulError",
    "LimitfulEvent",
    "LimitfulWarning",
    "ManualQuota",
    "Ok",
    "OutcomeClass",
    "OverweightItemError",
    "PeerEvicted",
    "ProbeFailed",
    "ProbeRefreshed",
    "QueueFullError",
    "RateJobOptions",
    "RefillQuota",
    "Reject",
    "RejectedError",
    "ResetQuota",
    "RetryEvent",
    "RetryExhaustedError",
    "RetryFinished",
    "SlidingWindow",
    "StartEstimate",
    "StateChanged",
    "Subscription",
    "SynchronizationDegraded",
    "SynchronizationRecovered",
    "TaskFailedError",
    "TimedOutError",
    "TokenBucket",
    "UnboundedWait",
    "UnmatchedGroupError",
    "Wait",
    "WaitingRoomFullError",
    "capture",
    "current_job",
}


def test_package_can_be_imported() -> None:
    assert import_module("limitful").__name__ == "limitful"


def test_all_lists_the_public_names_in_order() -> None:
    assert list(limitful.__all__) == sorted(limitful.__all__)
    assert len(set(limitful.__all__)) == len(limitful.__all__)
    # Later components add names; none of these may disappear.
    assert set(limitful.__all__) >= FOUNDATION
    assert all(hasattr(limitful, name) for name in limitful.__all__)


def test_nothing_public_is_left_out_of_all() -> None:
    public = {
        name
        for name, value in vars(limitful).items()
        if not name.startswith("_") and not inspect.ismodule(value) and name != "annotations"
    }

    assert public <= set(limitful.__all__)


def test_every_public_class_and_function_is_documented() -> None:
    for module in (limitful, limitful.testing):
        for name in module.__all__:
            value = getattr(module, name)
            if inspect.isclass(value) or inspect.isfunction(value):
                assert (value.__doc__ or "").strip(), name
                assert not (value.__doc__ or "").startswith(f"{name}("), name


def test_testing_helpers_live_in_their_own_module() -> None:
    assert sorted(limitful.testing.__all__) == [
        "EventRecorder",
        "FakeRedisAdapter",
        "ManualClock",
        "settle",
    ]
    assert "ManualClock" not in limitful.__all__


def test_version_comes_from_the_package_metadata() -> None:
    assert limitful.__version__ == metadata.version("limitful")


# OB-009 (helper only): the core package declares no observability dependency.
def test_the_core_has_no_runtime_dependencies() -> None:
    requirements = metadata.requires("limitful") or []

    assert [line for line in requirements if "extra ==" not in line] == []
