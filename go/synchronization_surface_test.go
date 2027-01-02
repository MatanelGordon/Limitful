package limitful_test

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// semanticScope has nothing but the methods of [limitful.SynchronizationScope]
// and notes which of them are used.
type semanticScope struct {
	limitful.SynchronizationScope

	mu   sync.Mutex
	used map[string]int
}

func (s *semanticScope) note(operation string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.used[operation]++
}

func (s *semanticScope) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	s.note("Claim")
	return s.SynchronizationScope.Claim(ctx, claim)
}

func (s *semanticScope) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	s.note("Release")
	return s.SynchronizationScope.Release(ctx, grant)
}

// SP-017: every coordinated controller is built and works with a scope that
// offers the operations of the interface and nothing else.
func TestControllersNeedOnlyTheOperationsOfAScope(t *testing.T) {
	type gate interface {
		Do(context.Context, func(context.Context) error) error
	}
	for name, test := range map[string]struct {
		build    func(limitful.SynchronizationScope) (gate, func(limitful.ShutdownMode), error)
		releases int // a rate holds nothing that would be released
	}{
		"rate": {func(s limitful.SynchronizationScope) (gate, func(limitful.ShutdownMode), error) {
			c, err := limitful.NewRateController(1, limitful.WithSynchronization(s))
			if err != nil {
				return nil, nil, err
			}
			return c, c.Close, nil
		}, 1},
		"throughput": {func(s limitful.SynchronizationScope) (gate, func(limitful.ShutdownMode), error) {
			c, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(), limitful.WithSynchronization(s))
			if err != nil {
				return nil, nil, err
			}
			return c, c.Close, nil
		}, 0},
		"grouped": {func(s limitful.SynchronizationScope) (gate, func(limitful.ShutdownMode), error) {
			c, err := limitful.NewGroupedRateController(cardAndBank(1, 1), limitful.WithSynchronization(s))
			if err != nil {
				return nil, nil, err
			}
			return c.For("card"), c.Close, nil
		}, 1},
		"dynamic": {func(s limitful.SynchronizationScope) (gate, func(limitful.ShutdownMode), error) {
			c, err := limitful.NewDynamicGroupController(sameKey, slotsFor(1), time.Minute, 1, limitful.WithSynchronization(s))
			if err != nil {
				return nil, nil, err
			}
			return c.For("a"), c.Close, nil
		}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			provider, _ := newSync(t)
			scope := &semanticScope{SynchronizationScope: provider.Scope("orders"), used: map[string]int{}}
			c, closeIt, err := test.build(scope)
			if err != nil {
				t.Fatal(err)
			}
			wantNil(t, c.Do(t.Context(), nothing))
			closeIt(limitful.Drain)
			if claims, releases := scope.used["Claim"], scope.used["Release"]; claims != 1 || releases != test.releases {
				t.Errorf("%d claims and %d releases for one job, want 1 and %d", claims, releases, test.releases)
			}
		})
	}
}

// SP-017: a scope and a provider are asked in the terms of this library only.
// None of their methods passes a backend's client or a command.
func TestSynchronizationHasNoRawSurface(t *testing.T) {
	library := reflect.TypeFor[limitful.SynchronizationClaim]().PkgPath()
	for _, surface := range []struct {
		of      reflect.Type
		methods []string
	}{
		{
			reflect.TypeFor[limitful.SynchronizationScope](),
			[]string{"Capabilities", "Claim", "Name", "Notify", "Release", "Snapshot", "Withdraw"},
		},
		{
			reflect.TypeFor[limitful.SynchronizationProvider](),
			[]string{"Capabilities", "Close", "Done", "Scope", "Snapshot", "Subscribe"},
		},
	} {
		var methods []string
		for method := range surface.of.Methods() {
			methods = append(methods, method.Name)
			var passed []reflect.Type
			for in := range method.Type.Ins() {
				passed = append(passed, in)
			}
			for out := range method.Type.Outs() {
				passed = append(passed, out)
			}
			for _, t1 := range passed {
				if t1.Kind() == reflect.Pointer {
					t1 = t1.Elem()
				}
				// A function or a channel of this signature carries no value.
				plain := t1.PkgPath() == "" && (t1.Kind() == reflect.Int || t1.Kind() == reflect.String ||
					t1.Kind() == reflect.Func && t1.NumIn() == 0 && t1.NumOut() == 0 ||
					t1.Kind() == reflect.Chan && t1.Elem().Size() == 0)
				if !plain && t1.PkgPath() != library && t1.PkgPath() != "context" && t1 != reflect.TypeFor[error]() {
					t.Errorf("%v.%s passes %v", surface.of, method.Name, t1)
				}
			}
		}
		slices.Sort(methods)
		if !slices.Equal(methods, surface.methods) {
			t.Errorf("%v has methods %v, want %v", surface.of, methods, surface.methods)
		}
	}
}
