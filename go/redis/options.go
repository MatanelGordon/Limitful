package redis

import (
	"errors"
	"fmt"
	"reflect"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Option interfaces. Each constructor accepts one of them, so an option that
// the constructor does not support fails to compile. This package implements
// them all; they cannot be implemented elsewhere.
type (
	// HealthcheckOption configures [NewRedisHealthcheck].
	HealthcheckOption interface{ healthcheckOption() option }
	// AccurateOption configures [NewRedisSynchronization]. No such option
	// exists yet.
	AccurateOption interface{ accurateOption() option }
	// LooseOption configures [NewLooseRedisSynchronization].
	LooseOption interface{ looseOption() option }
)

// OutageMembership says how an instance counts its peers while Redis is
// unreachable.
type OutageMembership int

// Frozen keeps the last known number of instances. The share of this instance
// may shrink during an outage, never grow. It is the default.
const Frozen OutageMembership = iota

const (
	defaultKeyPrefix      = "limitful"
	defaultHeartbeatEvery = 10 * time.Second
	defaultStaleAfter     = 45 * time.Second
	defaultBackendTimeout = 500 * time.Millisecond
	defaultResampleEvery  = time.Minute
)

// config is what the options of every constructor set.
type config struct {
	instanceID     string
	keyPrefix      string
	heartbeatEvery time.Duration
	staleAfter     time.Duration
	backendTimeout time.Duration
	startupShare   int // zero for the utility's own limit
	clock          limitful.Clock
	resampleEvery  time.Duration
}

// option is one setting. A problem refuses the value.
type option struct {
	name, problem string
	apply         func(*config)
}

func (o option) healthcheckOption() option { return o }

type looseOption option

func (o looseOption) looseOption() option { return option(o) }

// WithInstanceID names this process, for example after its host. A random part
// is always added, so that a restarted process, or two processes with one
// name, never take each other's claims for their own. Without this option the
// name is only random.
func WithInstanceID(id string) HealthcheckOption {
	return option{"WithInstanceID", notEmpty(id), func(c *config) { c.instanceID = id }}
}

// WithKeyPrefix starts every key with prefix instead of "limitful". Services
// share limits only under the same prefix. It must not contain braces, which
// Redis Cluster gives a meaning.
func WithKeyPrefix(prefix string) HealthcheckOption {
	problem := notEmpty(prefix)
	if untagged(prefix) != prefix {
		problem = "must not contain '{', '}' or '%'"
	}
	return option{"WithKeyPrefix", problem, func(c *config) { c.keyPrefix = prefix }}
}

// WithHeartbeatEvery sets how often this instance reports that it is alive.
// The default is 10 seconds.
func WithHeartbeatEvery(d time.Duration) HealthcheckOption {
	return option{"WithHeartbeatEvery", milliseconds(d), func(c *config) { c.heartbeatEvery = d }}
}

// WithStaleAfter sets how long an instance may be silent before the others
// remove it and its claims. The default is 45 seconds. It must leave room for
// one missed heartbeat.
func WithStaleAfter(d time.Duration) HealthcheckOption {
	return option{"WithStaleAfter", milliseconds(d), func(c *config) { c.staleAfter = d }}
}

// WithBackendTimeout sets how long one call to Redis may take. A slower call
// means that Redis is down. The default is 500 milliseconds.
func WithBackendTimeout(d time.Duration) HealthcheckOption {
	return option{"WithBackendTimeout", milliseconds(d), func(c *config) { c.backendTimeout = d }}
}

// WithOutageMembership sets how peers are counted during an outage. [Frozen]
// is the default and the only policy so far.
func WithOutageMembership(m OutageMembership) HealthcheckOption {
	problem := ""
	if m != Frozen {
		problem = fmt.Sprintf("unknown policy %d", int(m))
	}
	return option{"WithOutageMembership", problem, func(*config) {}}
}

// WithStartupLocalShare caps every limit at n while this instance has never
// reached Redis, and so cannot know its share. The default is the utility's
// own limit.
func WithStartupLocalShare(n int) HealthcheckOption {
	problem := ""
	if n <= 0 {
		problem = fmt.Sprintf("must be positive, got %d", n)
	}
	return option{"WithStartupLocalShare", problem, func(c *config) { c.startupShare = n }}
}

// WithClock replaces the system clock for heartbeats, timeouts and local
// limits. The time of heartbeats and claims in Redis is always the server's.
func WithClock(clock limitful.Clock) HealthcheckOption {
	problem := ""
	if isNil(clock) {
		problem = "must not be nil"
	}
	return option{"WithClock", problem, func(c *config) { c.clock = clock }}
}

// WithResampleEvery sets how often a loose synchronizer takes over the number
// of live instances. It looks at every heartbeat, so a shorter interval than
// that has no effect. The default is one minute.
func WithResampleEvery(d time.Duration) LooseOption {
	return looseOption{"WithResampleEvery", milliseconds(d), func(c *config) { c.resampleEvery = d }}
}

// resolve applies options in order. The last value of an option wins, so only
// that value is validated.
func resolve[O any](options []O, read func(O) option) (*config, error) {
	c := &config{
		keyPrefix:      defaultKeyPrefix,
		heartbeatEvery: defaultHeartbeatEvery,
		staleAfter:     defaultStaleAfter,
		backendTimeout: defaultBackendTimeout,
		resampleEvery:  defaultResampleEvery,
		clock:          systemClock{},
	}
	var problems []error
	final := make(map[string]int, len(options))
	resolved := make([]option, len(options))
	for i, o := range options {
		if isNil(o) {
			problems = append(problems, fmt.Errorf("option %d is nil", i+1))
			continue
		}
		resolved[i] = read(o)
		final[resolved[i].name] = i
	}
	for i, o := range resolved {
		switch {
		case o.apply == nil || final[o.name] != i:
		case o.problem != "":
			problems = append(problems, fmt.Errorf("%s: %s", o.name, o.problem))
		default:
			o.apply(c)
		}
	}
	if len(problems) > 0 {
		return nil, configError(errors.Join(problems...))
	}
	return c, nil
}

// configError wraps cause, which names the refused setting.
func configError(cause error) error {
	return &limitful.Error{Kind: limitful.ErrInvalidConfig, Cause: cause}
}

// invalid reports a refused setting.
func invalid(setting, format string, args ...any) error {
	return configError(fmt.Errorf(setting+": "+format, args...))
}

func notEmpty(s string) string {
	if s == "" {
		return "must not be empty"
	}
	return ""
}

// milliseconds refuses durations that Redis could only keep as zero.
func milliseconds(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("must be at least 1ms, got %v", d)
	}
	return ""
}

// isNil reports whether v is nil or an interface holding a nil pointer.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	value := reflect.ValueOf(v)
	return value.Kind() == reflect.Pointer && value.IsNil()
}

// systemClock reads the process clock. Inside a testing/synctest bubble that
// is the bubble's virtual clock.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) AfterFunc(d time.Duration, fn func()) func() bool {
	return time.AfterFunc(d, fn).Stop
}
