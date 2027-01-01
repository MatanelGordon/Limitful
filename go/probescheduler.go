package limitful

// ProbeScheduler decides when the probes that share it may refresh. Obtain one
// from [ProbeFactory].
type ProbeScheduler interface {
	probeScheduler()
}
