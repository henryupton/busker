package engine

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/fake"
)

func change(action busker.Action, name string, holdsData bool) busker.Change {
	r := &busker.Resource{Kind: "thing", Name: name, HoldsData: holdsData}
	switch action {
	case busker.Create:
		return busker.Change{Action: action, Desired: r}
	case busker.Delete:
		return busker.Change{Action: action, Live: r}
	}
	return busker.Change{Action: action, Desired: r, Live: r}
}

func steps(log *[]string, queue, bus []busker.Change, fail string) []Step {
	return []Step{
		{Driver: "queue", Module: fake.Queue{Log: log}, Plan: busker.Plan{Changes: queue}},
		{Driver: "bus", Module: fake.Bus{Log: log, Fail: fail}, Plan: busker.Plan{Changes: bus}},
	}
}

func TestApply(t *testing.T) {
	type changes = []busker.Change
	tests := []struct {
		name       string
		queue, bus changes
		allow      bool
		want       []string
		err        string
	}{
		{"creates go destination first", changes{change(busker.Create, "q", false)}, changes{change(busker.Create, "b", false)}, false,
			[]string{"queue: create q", "bus: create b"}, ""},
		{"deletes go bus first", changes{change(busker.Delete, "q", false)}, changes{change(busker.Delete, "b", false)}, false,
			[]string{"bus: delete b", "queue: delete q"}, ""},
		{"deletes come last", changes{change(busker.Delete, "q1", false), change(busker.Update, "q2", false)}, changes{change(busker.Replace, "b1", false), change(busker.Delete, "b2", false)}, false,
			[]string{"queue: update q2", "bus: replace b1", "bus: delete b2", "queue: delete q1"}, ""},
		{"nothing to do", nil, nil, false, nil, ""},
		{"deleting events", changes{change(busker.Create, "q", false)}, changes{change(busker.Delete, "b", true)}, false,
			nil, "these hold events, so pass --allow-data-loss to remove them: thing b"},
		{"replacing something with events", changes{change(busker.Delete, "q", true)}, changes{change(busker.Replace, "b", true)}, false,
			nil, "these hold events, so pass --allow-data-loss to remove them: thing q, thing b"},
		{"updating something with events", nil, changes{change(busker.Update, "b", true)}, false, []string{"bus: update b"}, ""},
		{"deleting events when allowed", nil, changes{change(busker.Delete, "b", true)}, true, []string{"bus: delete b"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log []string
			err := Apply(context.Background(), busker.Broker{}, steps(&log, tt.queue, tt.bus, ""), tt.allow)
			if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
				t.Errorf("got error %v, want %q", err, tt.err)
			}
			if !reflect.DeepEqual(log, tt.want) {
				t.Errorf("got  %q\nwant %q", log, tt.want)
			}
		})
	}
}

func TestApplyErrorCoversEveryStep(t *testing.T) {
	var log []string
	err := Apply(context.Background(), busker.Broker{}, steps(&log,
		[]busker.Change{change(busker.Create, "q", false)},
		[]busker.Change{change(busker.Create, "b1", false), change(busker.Create, "b2", false)}, "b2"), false)
	var partial *busker.ApplyError
	if !errors.As(err, &partial) || len(partial.Done) != 2 || partial.Done[0].Resource().Name != "q" || partial.Done[1].Resource().Name != "b1" {
		t.Errorf("got %#v", err)
	}
	if err.Error() != "create b2: access denied" {
		t.Errorf("got %v", err)
	}
}

func TestPlan(t *testing.T) {
	created, removed := change(busker.Create, "b", false), change(busker.Delete, "b", false)
	leftover := change(busker.Delete, "old", false)
	busker.RegisterBus("bus", fake.Bus{Changes: []busker.Change{created}, Teardown: []busker.Change{removed}})
	busker.RegisterDestination("plain", fake.Destination{Port: "http"})
	busker.RegisterDestination("queue", fake.Queue{Changes: []busker.Change{leftover}})

	b := busker.Broker{Bus: busker.Bus{Name: "prod", Driver: "bus"}}
	got, err := Plan(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	// No destination uses the queue driver, but its leftovers still show up.
	if len(got) != 2 || got[0].Driver != "queue" || got[0].Plan.Changes[0].Resource().Name != "old" || got[1].Driver != "bus" {
		t.Errorf("got %+v", got)
	}

	b.Teardown = true
	if got, err = Plan(context.Background(), b); err != nil || got[1].Plan.Changes[0].Action != busker.Delete {
		t.Errorf("got %+v, %v", got, err)
	}
	if _, err := Plan(context.Background(), busker.Broker{Bus: busker.Bus{Driver: "nats"}}); err == nil {
		t.Error("an unknown bus driver should fail")
	}
}
