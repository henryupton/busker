package reconcile

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/henryupton/busker"
)

// memory is a Handler that records its calls.
type memory struct {
	live []busker.Resource
	fail string // name of a resource that can't be changed
	log  *[]string
}

func (m memory) List(_ context.Context, deployment string) ([]busker.Resource, error) {
	if deployment != "prod" {
		return nil, errors.New("wrong deployment")
	}
	return m.live, nil
}

func (m memory) record(action, name string) error {
	if name == m.fail {
		return errors.New("access denied")
	}
	*m.log = append(*m.log, action+" "+name)
	return nil
}

func (m memory) Create(_ context.Context, d busker.Resource) error { return m.record("create", d.Name) }
func (m memory) Update(_ context.Context, _, d busker.Resource) error {
	return m.record("update", d.Name)
}
func (m memory) Delete(_ context.Context, l busker.Resource) error { return m.record("delete", l.Name) }

type replacing struct{ memory }

func (r replacing) Replace(_ context.Context, _, d busker.Resource) error {
	return r.record("replace", d.Name)
}

func TestLive(t *testing.T) {
	bus, queue := res("", "b", nil), res("", "q", nil)
	got, err := Live(context.Background(), []Kind{
		{Name: "bus", Handler: memory{live: []busker.Resource{bus}}},
		{Name: "queue", Handler: memory{live: []busker.Resource{queue}}},
	}, "prod")
	if err != nil || len(got) != 2 || key(got[0]) != "bus/b" || key(got[1]) != "queue/q" {
		t.Errorf("got %+v, %v", got, err)
	}
	if _, err := Live(context.Background(), []Kind{{Name: "bus", Handler: memory{}}}, "x"); err == nil || err.Error() != "list bus: wrong deployment" {
		t.Errorf("got %v", err)
	}
}

func TestApply(t *testing.T) {
	a, b := res("queue", "a", nil), res("queue", "b", nil)
	all := []busker.Change{
		{Action: busker.Create, Desired: &a},
		{Action: busker.Update, Desired: &b, Live: &b},
		{Action: busker.Replace, Desired: &a, Live: &a},
		{Action: busker.Delete, Live: &b},
	}
	tests := []struct {
		name    string
		handler func(memory) Handler
		fail    string
		changes []busker.Change
		want    []string
		err     string
	}{
		{"replace without a Replacer", func(m memory) Handler { return m }, "", all, []string{"create a", "update b", "delete a", "create a", "delete b"}, ""},
		{"replace with a Replacer", func(m memory) Handler { return replacing{m} }, "", all, []string{"create a", "update b", "replace a", "delete b"}, ""},
		{"stop at the first error", func(m memory) Handler { return m }, "b", all, []string{"create a"}, "update queue b: access denied"},
		{"unknown kind", func(m memory) Handler { return m }, "", []busker.Change{{Action: busker.Create, Desired: &busker.Resource{Kind: "topic", Name: "t"}}}, nil, "create topic t: no handler for this kind"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log []string
			kinds := []Kind{{Name: "queue", Handler: tt.handler(memory{fail: tt.fail, log: &log})}}
			err := Apply(context.Background(), kinds, busker.Plan{Changes: tt.changes})
			if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
				t.Errorf("got error %v, want %q", err, tt.err)
			}
			if !reflect.DeepEqual(log, tt.want) {
				t.Errorf("got %v, want %v", log, tt.want)
			}
		})
	}
}

func TestApplyErrorListsWhatWasDone(t *testing.T) {
	var log []string
	a, b := res("queue", "a", nil), res("queue", "b", nil)
	err := Apply(context.Background(), []Kind{{Name: "queue", Handler: memory{fail: "b", log: &log}}}, busker.Plan{Changes: []busker.Change{
		{Action: busker.Create, Desired: &a}, {Action: busker.Create, Desired: &b},
	}})
	var partial *busker.ApplyError
	if !errors.As(err, &partial) || len(partial.Done) != 1 || partial.Done[0].Resource().Name != "a" {
		t.Errorf("got %#v", err)
	}
}

// meeting only finishes a create when it's been asked for three at once.
type meeting struct {
	memory
	arrived chan string
	all     *sync.WaitGroup
}

func (m meeting) Create(_ context.Context, r busker.Resource) error {
	m.all.Done()
	m.all.Wait()
	m.arrived <- r.Name
	if r.Name == "b" {
		return errors.New("access denied")
	}
	return nil
}

func TestTogether(t *testing.T) {
	var log []string
	m := meeting{memory{log: &log}, make(chan string, 3), &sync.WaitGroup{}}
	m.all.Add(3)
	var changes []busker.Change
	for _, name := range []string{"a", "b", "c"} {
		r := res("queue", name, nil)
		changes = append(changes, busker.Change{Action: busker.Create, Desired: &r})
	}
	last := res("queue", "old", nil)
	changes = append(changes, busker.Change{Action: busker.Delete, Live: &last})
	err := Apply(context.Background(), []Kind{{Name: "queue", Handler: m, Together: true}}, busker.Plan{Changes: changes})
	var partial *busker.ApplyError
	if !errors.As(err, &partial) || err.Error() != "create queue b: access denied" || len(partial.Done) != 2 || partial.Done[1].Resource().Name != "c" {
		t.Errorf("got %v after %+v", err, partial)
	}
	if len(m.arrived) != 3 || len(log) > 0 {
		t.Errorf("made %d, and then %v", len(m.arrived), log)
	}
}

// lagging lists a resource only after it's been asked a few times.
type lagging struct {
	memory
	before, after []busker.Resource
	asked         *int
	lag           int
}

func (l lagging) List(context.Context, string) ([]busker.Resource, error) {
	if *l.asked++; *l.asked <= l.lag {
		return l.before, nil
	}
	return l.after, nil
}

func TestSettle(t *testing.T) {
	a, b := res("queue", "a", nil), res("queue", "b", nil)
	created := []busker.Change{{Action: busker.Create, Desired: &a}}
	old, updated := res("queue", "a", map[string]any{"n": 1}), res("queue", "a", map[string]any{"n": 2})
	update := []busker.Change{{Action: busker.Update, Live: &old, Desired: &updated}}
	tests := []struct {
		name          string
		before, after []busker.Resource
		changes       []busker.Change
		lag, asked    int
		err           string
	}{
		{"waits for a new resource", []busker.Resource{b}, []busker.Resource{a, b}, created, 2, 3, ""},
		{"waits for a deleted one to go", []busker.Resource{a}, nil, []busker.Change{{Action: busker.Delete, Live: &a}}, 1, 2, ""},
		{"waits for an update to read back", []busker.Resource{old}, []busker.Resource{updated}, update, 1, 2, ""},
		{"never reads back", nil, []busker.Resource{old}, update, 0, 0, "queue a was changed, but the cloud gives back something different for n"},
		{"nothing to wait for", nil, nil, nil, 0, 0, ""},
		{"gives up", nil, nil, created, 0, 0, "queue a was changed, but the cloud's list doesn't show it yet. Wait a minute before running busker again"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			asked := 0
			kinds := []Kind{{Name: "queue", Handler: lagging{before: tt.before, after: tt.after, asked: &asked, lag: tt.lag}}}
			err := settle(context.Background(), kinds, "prod", tt.changes, time.Millisecond, 50*time.Millisecond)
			if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
				t.Errorf("got %v, want %q", err, tt.err)
			}
			if tt.err == "" && asked != tt.asked {
				t.Errorf("asked %d times, want %d", asked, tt.asked)
			}
		})
	}
}

func TestErrNotOurs(t *testing.T) {
	want := `queue "busker-prod--x" exists but isn't tagged as this deployment's, so busker won't touch it`
	if got := (ErrNotOurs{"queue", "busker-prod--x"}).Error(); got != want {
		t.Errorf("got %s", got)
	}
}
