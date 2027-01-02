package limitful_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// sharedController is one way to get a controller of the package.
type sharedController struct {
	// typeName is the exported type that the functions are submitted to.
	typeName string
	make     func(t *testing.T, observe func(limitful.Event)) (limitful.JobController, func(limitful.ShutdownMode))
}

var sharedControllers = map[string]sharedController{
	"rate": {"RateController", func(t *testing.T, observe func(limitful.Event)) (limitful.JobController, func(limitful.ShutdownMode)) {
		c := newRate(t, 2, limitful.WithObserver(observe))
		return c, c.Close
	}},
	"throughput": {"ThroughputController", func(t *testing.T, observe func(limitful.Event)) (limitful.JobController, func(limitful.ShutdownMode)) {
		c, err := limitful.NewThroughputController(10, time.Second, limitful.FixedWindow(), limitful.WithObserver(observe))
		if err != nil {
			t.Fatal(err)
		}
		return c, c.Close
	}},
	"static group": {"GroupGate", func(t *testing.T, observe func(limitful.Event)) (limitful.JobController, func(limitful.ShutdownMode)) {
		lanes := []limitful.Group[int]{limitful.NewGroup("even", 2, func(n int) bool { return n%2 == 0 })}
		c, err := limitful.NewGroupedRateController(lanes, limitful.WithObserver(observe))
		if err != nil {
			t.Fatal(err)
		}
		return c.For(4), c.Close
	}},
	"dynamic group": {"GroupGate", func(t *testing.T, observe func(limitful.Event)) (limitful.JobController, func(limitful.ShutdownMode)) {
		tenant := func(n int) string { return strconv.Itoa(n) }
		c, err := limitful.NewDynamicGroupController(tenant, limitful.ConcurrencyGroup(2, limitful.MaxQueued(5)),
			time.Minute, 10, limitful.WithObserver(observe))
		if err != nil {
			t.Fatal(err)
		}
		return c.For(4), c.Close
	}},
}

// JO-031, JO-036: a job can be shared through every controller of the package,
// and a shutdown refuses a call that could still join.
func TestShareThroughEveryController(t *testing.T) {
	for name, controller := range sharedControllers {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var events recorder
				c, shut := controller.make(t, events.observe)
				l := share(c)
				first, second := l.start(t.Context(), "a"), l.start(t.Context(), "a")
				go shut(limitful.Drain)
				synctest.Wait()
				_, err := l.call(t.Context(), "a")
				wantRefusal(t, err, limitful.ErrClosed, "")
				l.release <- answer{value: "x"}
				wantAnswer(t, first, "x")
				wantAnswer(t, second, "x")
				shut(limitful.Drain)

				joined := events.of(limitful.CallCoalesced)
				if l.runs.Load() != 1 || len(joined) != 1 {
					t.Fatalf("%d executions, %d joined", l.runs.Load(), len(joined))
				}
				if grouped := controller.typeName == "GroupGate"; grouped != (joined[0].Group != "") {
					t.Errorf("joined in group %q", joined[0].Group)
				}
				for _, e := range events.of(limitful.ItemComplete) {
					if e.Err == nil && (e.JobID != joined[0].JobID || e.Group != joined[0].Group) {
						t.Errorf("joined %+v, but the job was %+v", joined[0], e)
					}
				}
			})
		})
	}
}

// Every exported type with a DoWith method has a row in the test above, so that
// a new controller cannot be forgotten.
func TestShareKnowsEveryController(t *testing.T) {
	tested := map[string]bool{}
	for _, controller := range sharedControllers {
		tested[controller.typeName] = true
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string]bool{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range source.Decls {
			if method, ok := declaration.(*ast.FuncDecl); ok && method.Recv != nil && method.Name.Name == "DoWith" {
				if name := receiver(method.Recv.List[0].Type); ast.IsExported(name) {
					declared[name] = true
				}
			}
		}
	}
	if !maps.Equal(tested, declared) {
		t.Errorf("tested %v, declared %v", slices.Sorted(maps.Keys(tested)), slices.Sorted(maps.Keys(declared)))
	}
}

// receiver returns the type name of a method's receiver, without its pointer
// and type parameters.
func receiver(of ast.Expr) string {
	switch of := of.(type) {
	case *ast.StarExpr:
		return receiver(of.X)
	case *ast.IndexExpr:
		return receiver(of.X)
	case *ast.IndexListExpr:
		return receiver(of.X)
	case *ast.Ident:
		return of.Name
	}
	return ""
}

// A key function of a group runs for the shared job, not for one caller. Even
// one that leaves through runtime.Goexit must not leave the callers waiting.
func TestShareGroupKeyExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exit := func(int) string { runtime.Goexit(); return "" }
		c, err := limitful.NewDynamicGroupController(exit, limitful.ConcurrencyGroup(2, limitful.MaxQueued(5)), time.Minute, 10)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		if a := <-share(c.For(4)).start(t.Context(), "a"); a.err == nil {
			t.Errorf("got %q without an error", a.value)
		}
	})
}
