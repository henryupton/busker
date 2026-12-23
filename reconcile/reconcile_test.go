package reconcile

import (
	"context"
	"errors"
	"reflect"
	"testing"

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
		{"bus", memory{live: []busker.Resource{bus}}},
		{"queue", memory{live: []busker.Resource{queue}}},
	}, "prod")
	if err != nil || len(got) != 2 || key(got[0]) != "bus/b" || key(got[1]) != "queue/q" {
		t.Errorf("got %+v, %v", got, err)
	}
	if _, err := Live(context.Background(), []Kind{{"bus", memory{}}}, "x"); err == nil || err.Error() != "list bus: wrong deployment" {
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
			kinds := []Kind{{"queue", tt.handler(memory{fail: tt.fail, log: &log})}}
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
	err := Apply(context.Background(), []Kind{{"queue", memory{fail: "b", log: &log}}}, busker.Plan{Changes: []busker.Change{
		{Action: busker.Create, Desired: &a}, {Action: busker.Create, Desired: &b},
	}})
	var partial *busker.ApplyError
	if !errors.As(err, &partial) || len(partial.Done) != 1 || partial.Done[0].Resource().Name != "a" {
		t.Errorf("got %#v", err)
	}
}

func TestErrNotOurs(t *testing.T) {
	want := `queue "busker-prod--x" exists but isn't tagged as this deployment's, so busker won't touch it`
	if got := (ErrNotOurs{"queue", "busker-prod--x"}).Error(); got != want {
		t.Errorf("got %s", got)
	}
}
