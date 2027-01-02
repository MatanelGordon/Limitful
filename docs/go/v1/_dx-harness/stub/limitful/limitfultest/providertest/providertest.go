// Package providertest stubs the contract test for synchronization providers
// (synchronization-provider.md § Write your own provider).
package providertest

import (
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Subject is the provider under test and the controls over its world.
type Subject struct {
	Provider limitful.SynchronizationProvider
	Advance  func(d time.Duration)
	Join     func() limitful.SynchronizationProvider
	Crash    func(peer limitful.SynchronizationProvider)
	Outage   func(down bool)
}

func Test(t *testing.T, open func(t *testing.T) Subject) { panic("unimplemented") }

func TestIn(t *testing.T, surround func(t *testing.T, run func(*testing.T)), open func(t *testing.T) Subject) {
	panic("unimplemented")
}
