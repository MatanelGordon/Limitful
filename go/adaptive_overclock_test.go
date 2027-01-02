package limitful_test

import (
	"strings"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// AC-002, AC-003, AC-014, AC-016, AC-022: the shipped policy decides from one
// observation, with different boundaries for starting and ending an overclock.
func TestDefaultOverclockPolicyProposes(t *testing.T) {
	observe := func(effective, used int, change func(*limitful.Observation)) limitful.Observation {
		o := limitful.Observation{
			Nominal: 100, Minimum: 1, Maximum: 120, Effective: effective,
			Queued: 5, Utilization: float64(used) / float64(effective), Safe: true, Fresh: true,
		}
		if change != nil {
			change(&o)
		}
		return o
	}
	for name, test := range map[string]struct {
		observation limitful.Observation
		target      int
		reason      string
	}{
		"saturated":                  {observe(100, 100, nil), 120, "sustained-demand"},
		"at the enter threshold":     {observe(100, 90, nil), 120, "sustained-demand"},
		"below the enter threshold":  {observe(100, 89, nil), 100, "steady"},
		"busy, but nothing waits":    {observe(100, 100, func(o *limitful.Observation) { o.Queued = 0 }), 100, "steady"},
		"overclocked, still needed":  {observe(120, 120, nil), 120, "sustained-demand"},
		"between the two thresholds": {observe(120, 80, func(o *limitful.Observation) { o.Queued = 0 }), 120, "sustained-demand"},
		"below the exit threshold":   {observe(120, 79, nil), 100, "demand-fell"},
		"idle while overclocked":     {observe(120, 0, func(o *limitful.Observation) { o.Queued = 0 }), 100, "demand-fell"},
		"throttled":                  {observe(120, 120, func(o *limitful.Observation) { o.Throttled = 1 }), 100, "throttled"},
		"overloaded":                 {observe(120, 120, func(o *limitful.Observation) { o.Overloaded = 1 }), 100, "overloaded"},
		"unsafe":                     {observe(120, 120, func(o *limitful.Observation) { o.Safe = false }), 100, "unsafe"},
		"stale":                      {observe(120, 120, func(o *limitful.Observation) { o.Fresh = false }), 100, "stale"},
		"ceiling below nominal": {observe(80, 80, func(o *limitful.Observation) {
			o.Maximum = 80
			o.Throttled = 1
		}), 80, "throttled"},
		"minimum above nominal": {observe(150, 60, func(o *limitful.Observation) {
			o.Nominal, o.Minimum, o.Maximum, o.Queued = 150, 150, 200, 0
		}), 150, "steady"},
		"nominal of another": {observe(120, 120, func(o *limitful.Observation) { o.Nominal = 120 }), 100, "wrapped"},
	} {
		t.Run(name, func(t *testing.T) {
			got := limitful.DefaultOverclockPolicy(100).Propose(test.observation)
			if want := (limitful.CapacityProposal{Target: test.target, Reason: test.reason}); got != want {
				t.Errorf("got %+v, want %+v", got, want)
			}
		})
	}
}

// D-266: a nominal value that leaves no room to overclock is a warning.
func TestDefaultOverclockPolicyWarnsWithoutHeadroom(t *testing.T) {
	for nominal, warns := range map[int]bool{99: false, 100: true, 120: true, 0: true, -1: true} {
		warnings := limitful.DefaultOverclockPolicy(nominal).Check(100)
		if (len(warnings) == 1) != warns || len(warnings) > 1 {
			t.Errorf("nominal %d: got %v", nominal, warnings)
			continue
		}
		if warns && !strings.HasPrefix(warnings[0].String(), "DefaultOverclockPolicy: ") {
			t.Errorf("nominal %d: %q does not name the setting", nominal, warnings[0])
		}
	}
}
