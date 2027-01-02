package limitful

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

// WithMaxQueued bounds the number of admitted jobs waiting to start. The
// default is 1024. Size it as concurrency × tolerable wait ÷ job latency. A
// [DeferredRetryQueue] has no such jobs: there it bounds all unfinished ones,
// those that run included. With [WithSynchronization] the queue can hold more
// than this bound, as described there.
func WithMaxQueued(n int) QueueBoundOption {
	return option{"WithMaxQueued", positive(n), func(c *config) { c.maxQueued = n }}
}

// WithOverflow says what happens to a job that finds the queue full. The
// default is [Reject]. [Wait] also needs [WithMaxWaiting].
func WithOverflow(policy Overflow) QueueOption {
	problem := ""
	if policy < Reject || policy > UnboundedWait {
		problem = fmt.Sprintf("unknown policy %d", policy)
	}
	return option{"WithOverflow", problem, func(c *config) { c.overflow = policy }}
}

// WithMaxWaiting bounds the callers waiting outside a full queue. It is
// required with [Wait] and refused without it.
func WithMaxWaiting(n int) QueueOption {
	return option{"WithMaxWaiting", positive(n), func(c *config) { c.maxWaiting = n }}
}

// WithPreAdmissionTimeout bounds the time a caller waits outside a full queue.
// After that the caller gets [ErrTimedOut] at [PreAdmission] and the job never
// runs. Without it there is no limit. It needs [Wait] or [UnboundedWait].
func WithPreAdmissionTimeout(d time.Duration) QueueOption {
	return option{"WithPreAdmissionTimeout", positiveDuration(d), func(c *config) { c.preAdmissionTimeout = d }}
}

// WithQueueWaitTimeout bounds the time a job spends queued. An expired job is
// removed and never runs, and its caller gets [ErrTimedOut] at [QueueWait].
// Without it there is no limit.
func WithQueueWaitTimeout(d time.Duration) QueueOption {
	return option{"WithQueueWaitTimeout", positiveDuration(d), func(c *config) { c.queueWaitTimeout = d }}
}

// WithExecutionTimeout cancels the context of a job that has run for d. The
// slot stays taken until the function returns. Without it, running work is
// never timed out.
func WithExecutionTimeout(d time.Duration) ExecutionOption {
	return option{"WithExecutionTimeout", positiveDuration(d), func(c *config) { c.executionTimeout = d }}
}

// WithGracefulShutdownPeriod gives work that is running when Close is first
// called d to finish. After that its context is cancelled and jobs still
// queued by a drain are cancelled too. Without it, Close([Drain]) waits
// without a limit and Close([CancelPending]) cancels running contexts at once.
func WithGracefulShutdownPeriod(d time.Duration) ShutdownOption {
	return option{"WithGracefulShutdownPeriod", positiveDuration(d), func(c *config) { c.gracefulShutdown = d }}
}

// WithClock replaces the system clock for reading time and scheduling wake-ups.
// [NewProbe] refuses it beside [WithScheduler]: give it to [NewProbeFactory].
func WithClock(clock Clock) TimedOption {
	return option{"WithClock", notNil(clock), func(c *config) { c.clock = clock }}
}

// WithObserver calls observe synchronously for every event, outside every
// lock. Calls may be concurrent and a slow observer delays the work it
// observes. A panic in it is contained and reported to the subscriptions as a
// [Failed] event. Without a subscription nobody hears of it.
//
// Do not leave observe through [runtime.Goexit], which t.FailNow and t.Fatal
// call. It ends the goroutine that caused the event, which may be one that has
// called Do or Close, and the other events of that moment are lost. In a test,
// use t.Error.
//
// Do not close the observed controller from observe either: the shutdown waits
// for the work that is reporting the event, and so for itself.
func WithObserver(observe func(Event)) ObservedOption {
	return option{"WithObserver", notNil(observe), func(c *config) { c.observer = observe }}
}

// WithSynchronization shares the limit with every instance that uses the same
// scope. [NewRateController], [NewThroughputController],
// [NewGroupedRateController], [NewDynamicGroupController] and
// [NewDynamicGroupControllerFunc] accept it. The groups of the last three take
// the scope of their controller and none of their own. [NewParallelWorkers]
// refuses it: call a synchronized controller inside the work. The accumulators
// have no such option. Construction fails when the scope lacks a capability the
// utility needs, or has no name.
//
// It cannot be combined with [WithAdaptive], on a controller or on any of its
// groups. A claim carries a limit or a rate and nothing else, so a throughput
// controller or group also refuses it together with [WithQuota],
// [WithMinimumStartSpacing] and [WithSmooth]: each instance would enforce those
// on its own. The groups of [NewDynamicGroupControllerFunc] are checked when
// they are made, and a refused one fails the job with
// [ErrGroupResolutionFailed].
//
// A job is queued until the scope has answered for it, and stays queued when the
// answer is no. So that a free slot or credit can be asked for, a job is taken
// into a full queue while every job in it is still waiting for an answer. The
// queue can therefore hold more than [WithMaxQueued] says: as many jobs as can
// be asked about at once, if that is more. That is up to the concurrency of the
// controller or group, and for a rate up to its limit or, for a token bucket,
// its capacity.
func WithSynchronization(scope SynchronizationScope) CoordinatedOption {
	return option{"WithSynchronization", notNil(scope), func(c *config) { c.scope = scope }}
}

// WithAdaptive lets policy move the effective limit below the number given to
// the constructor, which stays the hard ceiling.
//
// On a grouping controller it is an option of each group, given to [NewGroup],
// [ConcurrencyGroup] or [ThroughputGroup]. Every group then adapts on its own,
// below its own limit, and its events name it. [WithGlobalConcurrency] does not
// move. The groups of one [GroupConfig] share its policy, classifier and safety
// function, which may be called for several of them at once.
//
// A shutdown stops the adaptation, so a drain runs at the limit in force when it
// began, or at the nominal one if that is lower. See [AdaptiveCapacityPolicy].
//
// Do not close the controller from policy, or from the functions given to
// [WithClassify] and [WithSafety]: the shutdown waits for them.
func WithAdaptive(policy AdaptiveCapacityPolicy) AdaptiveOption {
	return option{"WithAdaptive", notNil(policy), func(c *config) { c.adaptive = policy }}
}

// WithClassify gives failures a capacity meaning for [WithAdaptive]. Without
// it every failure is a [TransientFailure], which has none. It is not called
// for a success or a cancellation. An error that matches [context.Canceled]
// counts as a cancellation, whoever cancelled, unless the job timed out.
//
// classify must return at once: the caller of the failed job does not get its
// outcome, and the job keeps its slot, until it has.
func WithClassify(classify func(error) OutcomeClass) AdaptiveOption {
	return option{"WithClassify", notNil(classify), func(c *config) { c.classify = classify }}
}

// WithSafety supplies cached downstream health to [WithAdaptive]. An unsafe or
// stale reading returns a higher limit to nominal at the next evaluation.
// safety must return at once, as closing the controller waits for it.
func WithSafety(safety func() (safe, fresh bool)) AdaptiveOption {
	return option{"WithSafety", notNil(safety), func(c *config) { c.safety = safety }}
}

// WorkerSampler returns the number of workers wanted now.
//
// A number outside the configured bounds counts as the nearest bound, so zero
// asks for the minimum. Events and snapshots report the number after that. A
// negative number is invalid ([ErrContractViolation]). An invalid number, an
// error, a panic or a timeout keeps the current number and is announced by a
// [Failed] event.
//
// The function must return when ctx ends, which happens at the timeout and at
// shutdown. Until it returns, no other sample is taken and a shutdown waits.
type WorkerSampler func(ctx context.Context, now WorkerSnapshot) (int, error)

// WithSample lets sample adjust the number of workers at each sampling
// interval. Closing the owner waits for a running sample, without a limit if
// it ignores its context. See [WorkerSampler] for what it may return.
func WithSample(sample WorkerSampler) SamplingOption {
	return option{"WithSample", notNil(sample), func(c *config) { c.sample = sample }}
}

// WithSampleInterval sets the time between samples. The default is one second.
func WithSampleInterval(d time.Duration) SamplingOption {
	return option{"WithSampleInterval", positiveDuration(d), func(c *config) { c.sampleInterval = d }}
}

// WithMaxScalingDelta sets how many workers one sample may add or retire. The
// default is one.
func WithMaxScalingDelta(n int) SamplingOption {
	return option{"WithMaxScalingDelta", positive(n), func(c *config) { c.maxScalingDelta = n }}
}

// WithMinWorkers sets the lowest number of workers. The default is one.
func WithMinWorkers(n int) WorkerOption {
	return option{"WithMinWorkers", positive(n), func(c *config) { c.minWorkers = n }}
}

// WithSamplerTimeout bounds one sample. The default is the sampling interval.
func WithSamplerTimeout(d time.Duration) WorkerOption {
	return option{"WithSamplerTimeout", positiveDuration(d), func(c *config) { c.samplerTimeout = d }}
}

// StartupSampling says when the first sample runs.
type StartupSampling int

const (
	// SamplingImmediate samples as soon as the workers start. It is the default.
	SamplingImmediate StartupSampling = iota
	// SamplingDeferred waits one sampling interval first.
	SamplingDeferred
)

// String returns the value's stable lower-case name.
func (s StartupSampling) String() string {
	switch s {
	case SamplingImmediate:
		return "immediate"
	case SamplingDeferred:
		return "deferred"
	}
	return "startup-sampling(" + strconv.Itoa(int(s)) + ")"
}

// WithStartupSampling sets when the first sample runs. The default is
// [SamplingImmediate].
func WithStartupSampling(when StartupSampling) WorkerOption {
	problem := ""
	if when != SamplingImmediate && when != SamplingDeferred {
		problem = fmt.Sprintf("unknown value %d", when)
	}
	return option{"WithStartupSampling", problem, func(c *config) { c.startupSampling = when }}
}

// WithSmooth spreads starts evenly over the period instead of allowing bursts.
func WithSmooth(on bool) ThroughputOption {
	return option{"WithSmooth", "", func(c *config) { c.smooth = on }}
}

// WithMinimumStartSpacing sets the shortest time between two starts.
func WithMinimumStartSpacing(d time.Duration) ThroughputOption {
	return option{"WithMinimumStartSpacing", positiveDuration(d), func(c *config) { c.minimumStartSpacing = d }}
}

// WithQuota adds a credit balance that every start must also satisfy.
func WithQuota(quota Quota) ThroughputOption {
	return option{"WithQuota", quota.problem(), func(c *config) { c.quota = quota }}
}

func (q Quota) problem() string {
	switch {
	case q.kind == 0:
		return "must come from ManualQuota, RefillQuota or ResetQuota"
	case q.kind == quotaManual && q.capacity < 0:
		return fmt.Sprintf("initial balance must not be negative, got %d", q.capacity)
	case q.kind == quotaManual:
		return ""
	case q.capacity <= 0:
		return fmt.Sprintf("capacity must be positive, got %d", q.capacity)
	case q.kind == quotaRefill && q.amount <= 0:
		return fmt.Sprintf("refill amount must be positive, got %d", q.amount)
	case q.every <= 0:
		return fmt.Sprintf("interval must be positive, got %v", q.every)
	}
	return ""
}

// WithGlobalConcurrency bounds the jobs running across all groups together.
// Without it only the limits of the groups apply.
func WithGlobalConcurrency(n int) GlobalOption {
	return option{"WithGlobalConcurrency", positive(n), func(c *config) { c.globalConcurrency = n }}
}

// WithDefaultGroup sends inputs that match no group to the named group.
// Without it they fail with [ErrUnmatchedGroup].
func WithDefaultGroup(name string) GroupedOption {
	problem := ""
	if name == "" {
		problem = "must not be empty"
	}
	return option{"WithDefaultGroup", problem, func(c *config) { c.defaultGroup = name }}
}

// WithMaxConcurrentBatches sets how many batches may run at once. The default
// is one.
func WithMaxConcurrentBatches(n int) BatchOption {
	return option{"WithMaxConcurrentBatches", positive(n), func(c *config) { c.maxConcurrentBatches = n }}
}

// WithItemExecutionTimeout bounds how long a caller waits for its item once
// the batch has started. The batch itself goes on, as it does after
// [WithBatchExecutionTimeout].
func WithItemExecutionTimeout(d time.Duration) BatchOption {
	return option{"WithItemExecutionTimeout", positiveDuration(d), func(c *config) { c.itemTimeout = d }}
}

// WithBatchExecutionTimeout releases every caller still waiting for a batch
// that has run for d, with [ErrTimedOut] at the stage [Execution]. It does not
// stop the batch: the function's context stays alive and the batch keeps its
// slot until the function returns. A function that hangs therefore holds up
// every later batch, and Close, for good, so it must bound itself as well:
//
//	func(ctx context.Context, rows []Row) ([]limitful.Outcome[int64], error) {
//		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
//		defer cancel()
//		return insertRows(ctx, rows)
//	}
func WithBatchExecutionTimeout(d time.Duration) BatchOption {
	return option{"WithBatchExecutionTimeout", positiveDuration(d), func(c *config) { c.batchTimeout = d }}
}

// WithLenient accepts a batch function that returns fewer outcomes than
// inputs: the returned prefix is delivered and the remaining items fail.
func WithLenient(on bool) BatchOption {
	return option{"WithLenient", "", func(c *config) { c.lenient = on }}
}

// WithController runs every batch under a controller. When the controller does
// not let a batch start, its items fail with a [*TaskError], and the Stage of
// their [ItemComplete] events says where the batch waited: the stage of the
// controller's refusal, or [Queued] if that has none. An item whose batch
// failed while it ran has no Stage.
func WithController(controller Controller) BatchOption {
	return option{"WithController", notNil(controller), func(c *config) { c.controller = controller }}
}

// WithMaxBatchSize also bounds the number of items in a weighted batch.
func WithMaxBatchSize(n int) WeightedOption {
	return option{"WithMaxBatchSize", positive(n), func(c *config) { c.maxBatchSize = n }}
}

// WithAttempts sets the number of attempts, the first one included. The
// default is three.
func WithAttempts(n int) RetryPolicyOption {
	return option{"WithAttempts", positive(n), func(c *config) { c.attempts = n }}
}

// WithDelay sets a fixed wait before each retry. The default is 100 ms. It
// cannot be combined with [WithBackoff].
func WithDelay(d time.Duration) RetryPolicyOption {
	problem := ""
	if d < 0 {
		problem = fmt.Sprintf("must not be negative, got %v", d)
	}
	return option{"WithDelay", problem, func(c *config) { c.delay = d }}
}

// WithBackoff computes the wait before each retry. It cannot be combined with
// [WithDelay].
func WithBackoff(backoff Backoff) RetryPolicyOption {
	return option{"WithBackoff", notNil(backoff), func(c *config) { c.backoff = backoff }}
}

// WithShouldRetry replaces the default rule for which failures are retried.
// Cancellation, a closed controller, invalid configuration and panics are
// never retried, whatever it returns.
func WithShouldRetry(should func(error) bool) RetryPolicyOption {
	return option{"WithShouldRetry", notNil(should), func(c *config) { c.shouldRetry = should }}
}

// WithOnAttempt calls fn after every failed attempt.
func WithOnAttempt(fn func(Attempt)) RetryPolicyOption {
	return option{"WithOnAttempt", notNil(fn), func(c *config) { c.onAttempt = fn }}
}

// WithRetryPriority sets how readily a retry goes ahead of the jobs queued in
// the controller that the retried function calls. Every eighth start still goes
// to the oldest queued job. The first attempt, and retries or jobs that the
// function starts itself, have their own priority. Without a controller it has
// no effect.
func WithRetryPriority(priority RetryPriority) RetryPolicyOption {
	return option{"WithRetryPriority", priority.problem(), func(c *config) { c.retryPriority = priority }}
}

// WithRandom replaces the source of randomness of [RetryPriorityProbabilistic],
// its only use. It returns values in [0, 1).
func WithRandom(random func() float64) RetryPolicyOption {
	return option{"WithRandom", notNil(random), func(c *config) { c.random = random }}
}

// WithFreshFor sets how long a reading counts as fresh. The default is
// three times the refresh interval.
func WithFreshFor(d time.Duration) ProbeOption {
	return option{"WithFreshFor", positiveDuration(d), func(c *config) { c.freshFor = d }}
}

// WithRefreshTimeout bounds one refresh. The default is the refresh interval.
func WithRefreshTimeout(d time.Duration) ProbeOption {
	return option{"WithRefreshTimeout", positiveDuration(d), func(c *config) { c.refreshTimeout = d }}
}

// WithHistoryCapacity sets how many successful readings a probe keeps. The
// default is one.
func WithHistoryCapacity(n int) ProbeOption {
	return option{"WithHistoryCapacity", positive(n), func(c *config) { c.historyCapacity = n }}
}

// WithScheduler shares one scheduler between probes. See [ProbeFactory].
func WithScheduler(scheduler ProbeScheduler) ProbeOption {
	return option{"WithScheduler", notNil(scheduler), func(c *config) { c.scheduler = scheduler }}
}

// WithMaxConcurrentRefreshes bounds the refreshes running at once across a
// factory's probes. Without it every due probe refreshes immediately. A read
// that ignores its context keeps its place after its timeout, until it returns.
func WithMaxConcurrentRefreshes(n int) ProbeFactoryOption {
	return option{"WithMaxConcurrentRefreshes", positive(n), func(c *config) { c.maxRefreshes = n }}
}
