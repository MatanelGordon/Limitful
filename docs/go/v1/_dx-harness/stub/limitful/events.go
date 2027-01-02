package limitful

import "time"

// EventKind names a raw event. The docs spell kinds unprefixed.
type EventKind int

const (
	ItemComplete EventKind = iota + 1
	Failed
	CallCoalesced
	CreditsSpent
	EligibilityDelayed
	QuotaAdjusted
	GroupCreated
	GroupEvicted
	GroupCapacityReached
	WorkerStart
	WorkerStop
	WorkerComplete
	WorkerIncrement
	WorkerAmountChange
	Sample
	MaxBatch
	BatchExceeded
	CompensationError
	RetryFinished
	CapacityChanged
	CapacityRejected
	Refreshed
	Degraded
	Reconciling
	Recovered
)

// Event carries raw fields (observability.md § Raw fields and slog).
type Event struct {
	Kind         EventKind
	OccurredAt   time.Time
	ControllerID string
	Duration     time.Duration
	Stage        Stage
	Err          error
	JobID        string
	TaskName     string
	Group        string
	WorkerID     string
	BatchID      string
	Reason       string
	Size         int
	Attempts     int
	Weight       int
	Previous     int
	Current      int
	Desired      int
}

func (k EventKind) String() string    { panic("unimplemented") }
func (s Stage) String() string        { panic("unimplemented") }
func (c OutcomeClass) String() string { panic("unimplemented") }
