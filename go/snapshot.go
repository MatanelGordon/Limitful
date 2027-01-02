package limitful

// QueueSnapshot is the saturation of one queue owner at one instant. It is a
// detached value: reading it reserves nothing, and it may be stale as soon as
// it is returned.
type QueueSnapshot struct {
	// InFlight is the number of jobs whose function has not returned yet.
	InFlight int
	// Queued is the number of admitted jobs waiting to start.
	Queued int
	// Waiting is the number of callers waiting outside a full queue.
	Waiting int
	// QueuedCost is the total cost of the queued jobs.
	QueuedCost int
}

// CapacitySnapshot describes a limit that may be adjusted at run time.
type CapacitySnapshot struct {
	// Nominal is the normal limit.
	Nominal int
	// Effective is the limit in force now.
	Effective int
	// Minimum is the lowest limit an adjustment may reach.
	Minimum int
	// Maximum is the hard ceiling. No sampler or policy raises it.
	Maximum int
	// Reason is the bounded reason code of the last adjustment, or empty.
	Reason string
}

// WorkerSnapshot is a [CapacitySnapshot] counted in workers.
type WorkerSnapshot struct {
	CapacitySnapshot
	// Workers is the number of workers now.
	Workers int
	// DesiredWorkers is the number the last valid sample asked for.
	DesiredWorkers int
}

// RateSnapshot is the state of a [RateController] at one instant.
type RateSnapshot struct {
	QueueSnapshot
	// WorkerSnapshot describes the concurrency in force. A rate controller has
	// one worker for each job it may run at once.
	WorkerSnapshot
}
