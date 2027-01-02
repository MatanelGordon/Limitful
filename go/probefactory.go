package limitful

// ProbeFactory owns a group of probes that share one scheduler: one timer for
// all of them, and optionally a limit on the refreshes running at once. Each
// probe keeps its own readings, failures and freshness. Create one with
// [NewProbeFactory] and call Close when done.
//
// The factory does not limit how many probes it holds. Close a probe that is
// no longer needed, so that the factory forgets it.
type ProbeFactory struct {
	scheduler *probeScheduler
	done      chan struct{}
}

// NewProbeFactory returns a factory without probes. Create them with
// [NewProbe] and WithScheduler(factory.Scheduler()).
//
// Its error matches [ErrInvalidConfig] when an option is invalid.
func NewProbeFactory(options ...ProbeFactoryOption) (*ProbeFactory, error) {
	c, err := resolve(options, ProbeFactoryOption.probeFactoryOption)
	if err != nil {
		return nil, err
	}
	return &ProbeFactory{scheduler: newProbeScheduler(c.clock, c.maxRefreshes), done: make(chan struct{})}, nil
}

// Scheduler returns the scheduler for the factory's probes, which may have any
// result type. They also use the factory's clock. When more probes are due than
// [WithMaxConcurrentRefreshes] admits, the one due longest starts first, and a
// probe that waits through several intervals refreshes once.
func (f *ProbeFactory) Scheduler() ProbeScheduler { return f.scheduler }

// Close closes every probe of the factory, as [Probe.Close] does: it cancels
// all running refreshes together and returns when they have ended. The probes
// keep their last reading, and a new probe is refused with [ErrClosed]. Calling
// Close again only waits. Do not call it from a read function or an observer
// of one of the probes: it would wait for itself.
func (f *ProbeFactory) Close() {
	if f.scheduler.close() {
		close(f.done)
	}
	<-f.done
}

// Done returns a channel that is closed when Close has finished.
func (f *ProbeFactory) Done() <-chan struct{} { return f.done }
