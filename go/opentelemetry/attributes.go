package opentelemetry

import (
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// maxNamedSets bounds the memory spent on task names.
const maxNamedSets = 1000

// labels are the attributes of one measurement besides the component. Empty
// ones are left out.
type labels struct{ task, outcome, reason string }

// attributeSets builds each attribute set once, because that is most of the cost
// of a measurement. Sets with a task name are kept only up to maxNamedSets: the
// names are the caller's, and the others are few.
type attributeSets struct {
	component attribute.KeyValue

	mu    sync.RWMutex
	built map[labels]metric.MeasurementOption
}

func (a *attributeSets) attributes(l labels) metric.MeasurementOption {
	a.mu.RLock()
	set, ok := a.built[l]
	a.mu.RUnlock()
	if ok {
		return set
	}
	set = metric.WithAttributeSet(attribute.NewSet(a.list(l)...))
	a.mu.Lock()
	defer a.mu.Unlock()
	if l.task == "" || len(a.built) < maxNamedSets {
		a.built[l] = set
	}
	return set
}

// list returns the attributes in the order of their keys.
func (a *attributeSets) list(l labels) []attribute.KeyValue {
	all := append(make([]attribute.KeyValue, 0, 4), a.component)
	for _, next := range [...]struct{ key, value string }{
		{"outcome", l.outcome}, {"reason", l.reason}, {"task_name", l.task},
	} {
		if next.value != "" {
			all = append(all, attribute.String(next.key, next.value))
		}
	}
	return all
}
