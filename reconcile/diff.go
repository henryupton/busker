// Package reconcile is an optional toolkit for modules that manage their own resources.
package reconcile

import (
	"encoding/json"
	"reflect"
	"slices"

	"github.com/henryupton/busker"
)

// Diff compares what should exist with what does. Creates and updates follow the
// order of desired; deletes come last, in the reverse order of live.
func Diff(desired, live []busker.Resource) busker.Plan {
	have := map[string]busker.Resource{}
	for _, r := range live {
		have[key(r)] = r
	}
	var plan busker.Plan
	want := map[string]bool{}
	for _, d := range desired {
		want[key(d)] = true
		l, ok := have[key(d)]
		if !ok {
			plan.Changes = append(plan.Changes, busker.Change{Action: busker.Create, Desired: &d})
			continue
		}
		fields := changed(d.Spec, l.Spec)
		if len(fields) == 0 {
			continue
		}
		action := busker.Update
		if slices.ContainsFunc(fields, func(f string) bool { return slices.Contains(d.Fixed, f) }) {
			action = busker.Replace
		}
		plan.Changes = append(plan.Changes, busker.Change{Action: action, Desired: &d, Live: &l, Fields: fields})
	}
	for _, l := range slices.Backward(live) {
		if !want[key(l)] {
			plan.Changes = append(plan.Changes, busker.Change{Action: busker.Delete, Live: &l})
		}
	}
	return plan
}

func key(r busker.Resource) string { return r.Kind + "/" + r.Name }

// changed lists the declared fields that differ. Fields only the cloud knows about are ignored.
func changed(desired, live map[string]any) []string {
	var fields []string
	for name, want := range desired {
		if !reflect.DeepEqual(normal(want), normal(live[name])) {
			fields = append(fields, name)
		}
	}
	slices.Sort(fields)
	return fields
}

// normal round-trips through JSON so that 5 equals 5.0 and []string equals []any. An
// empty list or map becomes nil, because clouds differ on whether they return one.
func normal(v any) any {
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return v
	}
	switch o := out.(type) {
	case map[string]any:
		if len(o) == 0 {
			return nil
		}
	case []any:
		if len(o) == 0 {
			return nil
		}
	}
	return out
}
