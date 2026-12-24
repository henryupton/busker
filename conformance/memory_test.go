package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/deliver"
)

// memory is a bus that lives in this process. Each fault breaks one promise, to prove that
// the suite notices.
type memory struct {
	fault string

	mu       sync.Mutex
	live     []busker.Route
	received map[string][]json.RawMessage
	dead     map[string][]DeadLetter
	missed   []busker.Event
}

func (m *memory) Module() busker.BusModule { return m }

func (m *memory) Broker() busker.Broker {
	b := busker.Broker{Bus: busker.Bus{Name: "test"}}
	for _, name := range []string{"alpha", "beta"} {
		b.Sources = append(b.Sources, busker.Source{Name: name, Enabled: true, Events: Types})
	}
	for _, name := range []string{"hook", "ledger", "broken"} {
		b.Destinations = append(b.Destinations, busker.Destination{Name: name, Enabled: true, Endpoint: busker.Endpoint{Port: "memory"}})
	}
	return b
}

func (m *memory) Describe() busker.Description {
	return busker.Description{Capabilities: []string{"ordering"}}
}

func (m *memory) Publisher(context.Context, busker.Bus) (busker.Publisher, error) {
	return nil, errors.New("not used")
}

func (m *memory) Plan(_ context.Context, b busker.Broker) (busker.Plan, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	want := b.Routes
	if b.Teardown {
		want = nil
	}
	if len(want) == 0 && len(m.live) == 0 || m.fault != "never settles" && reflect.DeepEqual(want, m.live) {
		return busker.Plan{}, nil
	}
	return busker.Plan{Changes: []busker.Change{{Action: busker.Update, Desired: &busker.Resource{Kind: "routes", Name: "all"}}}}, nil
}

func (m *memory) Apply(_ context.Context, b busker.Broker, _ busker.Plan) error {
	if m.fault == "leaves things behind" && b.Teardown {
		return nil
	}
	if m.fault == "gap while changing" {
		m.mu.Lock()
		m.live = slices.DeleteFunc(slices.Clone(m.live), func(r busker.Route) bool { return r.Name == "moving" })
		m.mu.Unlock()
	}
	time.Sleep(20 * time.Millisecond)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fault == "ignores changes" && len(m.live) > 0 && !b.Teardown {
		return nil
	}
	m.live = nil
	if !b.Teardown {
		m.live = slices.Clone(b.Routes)
	}
	if m.fault == "catches up" {
		for _, e := range m.missed {
			m.deliver(e, e.Source)
		}
	}
	return nil
}

func (m *memory) PublishAs(ctx context.Context, source string, e busker.Event) error {
	if source != e.Source && m.fault != "no identity check" {
		return errors.New("access denied")
	}
	return m.Forge(ctx, e.Source, e)
}

func (m *memory) Forge(_ context.Context, source string, e busker.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deliver(e, source)
	return nil
}

func (m *memory) deliver(e busker.Event, envelope string) {
	matched := false
	for _, r := range m.live {
		bodyOK := e.Source == envelope || m.fault == "trusts the body"
		if !r.Enabled || !bodyOK || !slices.Contains(r.Sources, e.Source) || !slices.Contains(r.Types, e.Type) && m.fault != "no type filter" {
			continue
		}
		matched = true
		if r.Destination.Name == "broken" {
			if m.fault != "no dead letters" {
				attempts := r.Attempts
				if m.fault == "doesn't retry" {
					attempts = 1
				}
				m.dead[r.Name] = append(m.dead[r.Name], DeadLetter{e.ID, attempts})
			}
			continue
		}
		body := apply(r, e, m.fault == "rounds numbers")
		to := r.Destination.Name
		if m.fault == "out of order" && r.Ordered && len(m.received[to]) > 0 {
			m.received[to] = slices.Insert(m.received[to], len(m.received[to])-1, body)
			continue
		}
		m.received[to] = append(m.received[to], body)
	}
	if !matched {
		m.missed = append(m.missed, e)
	}
}

// apply maps with the code that a real worker uses.
func apply(r busker.Route, e busker.Event, lossy bool) json.RawMessage {
	raw, _ := json.Marshal(e)
	d, err := deliver.New([]busker.Route{r})
	if err != nil {
		panic(err)
	}
	var c caught
	if err := d.Deliver(context.WithValue(context.Background(), caughtKey{}, &c), r.Name, raw); err != nil {
		panic(err)
	}
	if lossy {
		var rounded map[string]any
		_ = json.Unmarshal(c.body, &rounded)
		c.body, _ = json.Marshal(rounded)
	}
	return c.body
}

type (
	caught    struct{ body []byte }
	caughtKey struct{}
	catcher   struct{}
)

func init() { busker.RegisterSender("memory", catcher{}) }

func (catcher) Send(ctx context.Context, _ busker.Endpoint, _ string, m busker.Message) error {
	ctx.Value(caughtKey{}).(*caught).body = m.Body
	return nil
}

func (m *memory) Timing() Timing {
	return Timing{Arrive: 100 * time.Millisecond, Quiet: 10 * time.Millisecond, Poll: 5 * time.Millisecond}
}

func (m *memory) Received(_ context.Context, destination string) ([]json.RawMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.received[destination]), nil
}

func (m *memory) DeadLetters(_ context.Context, route string) ([]DeadLetter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.dead[route]), nil
}

func TestSuite(t *testing.T) {
	tests := map[string]string{ // fault: the check that should catch it
		"":                     "",
		"never settles":        "plan is empty after an apply",
		"no identity check":    "a source can't publish as another",
		"trusts the body":      "doesn't deliver what it shouldn't",
		"no type filter":       "doesn't deliver what it shouldn't",
		"no dead letters":      "retries, then dead-letters",
		"doesn't retry":        "retries, then dead-letters",
		"out of order":         "keeps each subject in order",
		"ignores changes":      "applies a change",
		"catches up":           "starts a re-enabled subscription from now",
		"gap while changing":   "misses nothing when a destination changes",
		"leaves things behind": "cleans up",
		"rounds numbers":       "maps the payload",
	}
	for fault, want := range tests {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			m := &memory{fault: fault, received: map[string][]json.RawMessage{}, dead: map[string][]DeadLetter{}}
			var failed []string
			for _, r := range Check(context.Background(), m, func(string, ...any) {}) {
				if r.Err != nil {
					failed = append(failed, r.Name)
				}
			}
			if want == "" && len(failed) > 0 || want != "" && !slices.Contains(failed, want) {
				t.Errorf("failed %q, want %q among them", failed, want)
			}
		})
	}
}
