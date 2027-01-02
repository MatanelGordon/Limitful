package limitful

// EventSource delivers the events of a [SynchronizationProvider] implemented
// outside this package. Its zero value is not usable; create one with
// [NewEventSource]. It is safe for concurrent use.
type EventSource struct{ hub *eventHub }

// NewEventSource returns a source whose events carry id as their ControllerID
// and the time of clock. A nil clock is the system clock.
func NewEventSource(id string, clock Clock) *EventSource {
	if isNil(clock) {
		clock = systemClock{}
	}
	return &EventSource{hub: newEventHub(id, clock, nil)}
}

// Subscribe returns a stream that holds up to buffer undelivered events.
// Further events are dropped and counted. After Close the stream is already
// closed.
func (s *EventSource) Subscribe(buffer int) *Subscription { return s.hub.subscribe(buffer) }

// Emit delivers e to every subscription and never blocks. It fills in
// ControllerID and OccurredAt if they are not set.
func (s *EventSource) Emit(e Event) { s.hub.emit(e) }

// Close ends every subscription. Calling it again does nothing.
func (s *EventSource) Close() { s.hub.close() }
