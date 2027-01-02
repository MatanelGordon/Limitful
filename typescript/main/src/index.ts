/**
 * Queues, limits and batching for asynchronous functions.
 *
 * @packageDocumentation
 */

export type {
  AdaptiveCapacityPolicy,
  AdaptiveDecision,
  AdaptiveEvent,
  AdaptiveOutcome,
  AdaptivePolicyOptions,
  AdaptivePolicyState,
  AdaptiveSample,
  AdaptiveSettings,
  AdaptiveSnapshot,
  CapacityPhase,
  CapacityProposal,
  CapacityReason,
  OverclockOptions,
  PolicyCheck,
  SafetyReading,
  SafetySignal,
} from "./adaptive-capacity.js";
export {
  createAdaptivePolicy,
  createDefaultOverclockPolicy,
} from "./adaptive-capacity.js";
export type {
  AccumulatorError,
  AccumulatorEvent,
  AccumulatorSnapshot,
  AsyncAccumulator,
  AsyncAccumulatorOptions,
  BatchBounds,
  BatchContext,
  BatchController,
  BatchError,
  BatchFunction,
  BatchStoppedError,
  BatchTrigger,
  CompensationContext,
  Correlation,
  FlushError,
  OverMaxPolicy,
} from "./async-accumulator.js";
export { createAsyncAccumulator } from "./async-accumulator.js";
export type {
  GroupAdmission,
  GroupDefinition,
  GroupDefinitions,
  GroupedRateController,
  GroupedRateControllerOptions,
  GroupedRateEvent,
  GroupedRateSnapshot,
  GroupSnapshot,
  UnmatchedGroup,
} from "./grouped-rate-controller.js";
export { createGroupedRateController } from "./grouped-rate-controller.js";
export type {
  DynamicGroupAdmission,
  DynamicGroupConfiguration,
  DynamicGroupController,
  DynamicGroupControllerOptions,
  DynamicGroupEvent,
  DynamicGroupQueueOptions,
  DynamicGroupSnapshot,
  DynamicRateGroup,
  DynamicThroughputGroup,
  GroupConfigurationSource,
  GroupLifecycleEvent,
  MaxConcurrency,
  UnknownGroup,
} from "./dynamic-group-controller.js";
export { createDynamicGroupController } from "./dynamic-group-controller.js";
export type { RandomSource } from "./backoff.js";
export { exponentialBackoff, exponentialBackoffPolicy } from "./backoff.js";
export type {
  AnyControlledFunction,
  ControlledParts,
  OutcomeClass,
  RetryCallOptions,
  RetryContext,
  RetryError,
  RetryEvent,
  RetryExhaustedError,
  RetryFailure,
  RetryOptions,
  RetryPolicyError,
  RetryPriority,
  RetryValue,
  TaskThrewError,
} from "./retry.js";
export { withRetry } from "./retry.js";
export type {
  DeferredRetryEvent,
  DeferredRetryJob,
  DeferredRetryOutcome,
  DeferredRetryQueue,
  DeferredRetryQueueOptions,
  DeferredRetrySnapshot,
  DeferredRetryStatus,
  DeferredRetrySubmitError,
} from "./deferred-retry-queue.js";
export { createDeferredRetryQueue } from "./deferred-retry-queue.js";
export type { Clock, ClockTimer, ClockTimerOptions } from "./clock.js";
export { systemClock } from "./clock.js";
export type {
  AdmissionOptions,
  Awaitable,
  CallOptions,
  CloseOptions,
  CommonControllerOptions,
  ConcurrencyCallOptions,
  ConfigurationWarning,
  ControlledFunction,
  Controller,
  ControllerEvent,
  ControllerSnapshot,
  ControllerState,
  DuplicatePolicy,
  JobTotals,
  MapOptions,
  Overflow,
  OwnerOptions,
  QueueOptions,
  ResultTask,
  StartDeadline,
  StartEstimate,
  Task,
  TaskContext,
  WrapOptions,
} from "./controller.js";
export { startWithin } from "./controller.js";
export type { Duration } from "./duration.js";
export { milliseconds, minutes, seconds } from "./duration.js";
export type {
  CancellationReason,
  CloseError,
  GroupCapacityError,
  GroupRoutingError,
  LimitfulError,
  TaskFailed,
} from "./errors.js";
export type {
  Probe,
  ProbeAttemptContext,
  ProbeClosedError,
  ProbeContext,
  ProbeCurrent,
  ProbeError,
  ProbeEvent,
  ProbeFailure,
  ProbeOptions,
  ProbeReadError,
  ProbeSample,
  ProbeScheduler,
  ProbeSchedulerOptions,
  ProbeSnapshot,
  ProbeUpdateError,
  ProbeValue,
} from "./probe.js";
export { createProbe, createProbeScheduler } from "./probe.js";
export type {
  RateController,
  RateControllerEvent,
  RateControllerOptions,
  RateControllerSnapshot,
  SlotEvent,
} from "./rate-controller.js";
export { createRateController } from "./rate-controller.js";
export type { LimitfulPromise, LimitfulResult, Result } from "./result.js";
export { LimitfulException } from "./result.js";
export { createInMemorySynchronization } from "./synchronization/in-memory.js";
export type {
  ClaimDecision,
  ClaimIdentity,
  CoordinatedSnapshot,
  GrantedClaim,
  InMemoryScope,
  InMemorySynchronization,
  InMemorySynchronizationOptions,
  SynchronizationCapability,
  SynchronizationClaim,
  SynchronizationCloseError,
  SynchronizationError,
  SynchronizationEvent,
  SynchronizationHealth,
  SynchronizationMode,
  SynchronizationProvider,
  SynchronizationProviderSnapshot,
  SynchronizationScope,
  SynchronizationSnapshot,
} from "./synchronization/types.js";
export type {
  QuotaAdjustment,
  QuotaAdjustmentError,
  ThroughputController,
  ThroughputControllerOptions,
  ThroughputEvent,
  ThroughputOnlyEvent,
  ThroughputSnapshot,
  ThroughputUpdate,
  UpdateError,
} from "./throughput-controller.js";
export { createThroughputController } from "./throughput-controller.js";
export type {
  Quota,
  ThroughputRule,
  ThroughputStrategy,
} from "./throughput-rule.js";
