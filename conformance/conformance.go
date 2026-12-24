// Package conformance checks that a bus module keeps the promises in busker's design. It
// deploys to a real bus, publishes, and watches what arrives.
package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
)

// Harness connects the suite to one bus.
type Harness interface {
	Module() busker.BusModule

	// Broker has no routes. It needs two sources, alpha and beta, and three destinations:
	// hook, which accepts everything; ledger, which keeps the order it receives; and
	// broken, which refuses everything.
	Broker() busker.Broker

	// PublishAs publishes with the identity that the broker gives a source.
	PublishAs(ctx context.Context, source string, e busker.Event) error

	// Forge publishes e with source's identity and routing fields, whatever e.Source says.
	Forge(ctx context.Context, source string, e busker.Event) error

	// Received returns every body a destination has been sent so far, oldest first.
	Received(ctx context.Context, destination string) ([]json.RawMessage, error)

	// DeadLetters returns every event a route has given up on so far.
	DeadLetters(ctx context.Context, route string) ([]DeadLetter, error)

	// Timing says how long the bus needs. The zero value suits one that delivers in seconds.
	Timing() Timing
}

type DeadLetter struct {
	EventID  string
	Attempts int
}

// Timing says how long to wait.
type Timing struct {
	Arrive time.Duration // for something that should happen
	Quiet  time.Duration // before deciding something hasn't happened
	Poll   time.Duration
}

type Result struct {
	Name string
	Err  error
}

// Run fails the test for each promise the bus breaks.
func Run(t *testing.T, h Harness) {
	for _, r := range Check(context.Background(), h, t.Logf) {
		t.Run(r.Name, func(t *testing.T) {
			if r.Err != nil {
				t.Error(r.Err)
			}
		})
	}
}

// types that the suite publishes. Both sources declare them all.
var Types = []string{"made", "sold", "step", "later", "moving", "ignored"}

type suite struct {
	Harness
	Timing
	log     func(string, ...any)
	broker  busker.Broker
	results []Result
	ready   map[string]bool // sources known to have publish rights by now
}

// Check deploys, runs every check, and destroys the deployment again.
func Check(ctx context.Context, h Harness, log func(string, ...any)) []Result {
	timing := h.Timing()
	if timing == (Timing{}) {
		timing = Timing{Arrive: 90 * time.Second, Quiet: 20 * time.Second, Poll: time.Second}
	}
	s := &suite{Harness: h, Timing: timing, log: log, broker: h.Broker(), ready: map[string]bool{}}
	s.broker.Routes = s.routes()

	deployed := s.check("deploys", func() error { return s.apply(ctx) })
	if deployed {
		s.check("plan is empty after an apply", func() error { return s.expectNoChanges(ctx) })
		s.first(ctx)
		s.changes(ctx)
		s.moves(ctx)
	}
	s.check("cleans up", func() error {
		s.broker.Teardown = true
		if err := s.apply(ctx); err != nil {
			return err
		}
		return s.expectNoChanges(ctx)
	})
	return s.results
}

func (s *suite) check(name string, do func() error) bool {
	start := time.Now()
	err := do()
	s.results = append(s.results, Result{name, err})
	outcome := "ok"
	if err != nil {
		outcome = err.Error()
	}
	s.log("%-32s %5.1fs  %s", name, time.Since(start).Seconds(), outcome)
	return err == nil
}

func (s *suite) routes() []busker.Route {
	to := func(name string) busker.Destination {
		i := slices.IndexFunc(s.broker.Destinations, func(d busker.Destination) bool { return d.Name == name })
		return s.broker.Destinations[i]
	}
	alpha := []string{"alpha"}
	return []busker.Route{
		{Name: "whole", Enabled: true, Sources: alpha, Types: []string{"made"}, Destination: to("hook"), Attempts: 5},
		{Name: "from-beta", Enabled: true, Sources: []string{"beta"}, Types: []string{"made"}, Destination: to("hook"), Attempts: 5},
		{Name: "mapped", Enabled: true, Sources: alpha, Types: []string{"sold"}, Destination: to("hook"), Attempts: 5, Payload: map[string]any{
			"id": "$.id", "email": "$.data.customer.email", "ref": "$.data.customer-ref", "tags": "$.data.tags", "price": "$.data.price", "big": "$.data.big",
			"skus": "$.data.lines.sku", "sizes": "$.data.lines.sizes", "only_sku": "$.data.single.sku", "missing": "$.data.nope.nothing", "kind": "sale", "percent": "100%}", "count": 5, "flag": true,
		}},
		{Name: "refused", Enabled: true, Sources: alpha, Types: []string{"made"}, Destination: to("broken"), Attempts: 3},
		{Name: "in-order", Enabled: true, Sources: alpha, Types: []string{"step"}, Destination: to("ledger"), Attempts: 5, Ordered: s.can("ordering")},
		{Name: "paused", Enabled: false, Sources: alpha, Types: []string{"later"}, Destination: to("hook"), Attempts: 5},
		{Name: "moving", Enabled: true, Sources: alpha, Types: []string{"moving"}, Destination: to("ledger"), Attempts: 5, Ordered: s.can("ordering")},
	}
}

func (s *suite) can(capability string) bool {
	return slices.Contains(s.Module().Describe().Capabilities, capability)
}

func (s *suite) route(name string) *busker.Route {
	i := slices.IndexFunc(s.broker.Routes, func(r busker.Route) bool { return r.Name == name })
	return &s.broker.Routes[i]
}

const steps = 50

// big needs more digits than a floating-point number can hold.
const big int64 = 9007199254740993

// first publishes one of everything and checks what became of it.
func (s *suite) first(ctx context.Context) {
	whole := event("alpha", "made", "whole-1", "thing-1", map[string]any{"n": 1.5, "text": "café & <b>", "list": []int{1}})
	sold := event("alpha", "sold", "sold-1", "thing-1", map[string]any{
		"customer": map[string]any{"email": "a@example.com"}, "customer-ref": "c-1", "tags": []string{"only"}, "price": 12.5, "big": big,
		"lines": []any{map[string]any{"sku": "a", "sizes": []int{1, 2}}, map[string]any{"sku": "b", "sizes": []int{3}}}, "single": []any{map[string]any{"sku": "c"}},
	})
	s.check("publishes", func() error {
		for _, e := range []busker.Event{
			whole, sold,
			event("beta", "made", "beta-1", "thing-1", nil),
			event("alpha", "ignored", "ignored-1", "thing-1", nil),
			event("alpha", "later", "later-1", "thing-1", nil),
		} {
			if err := s.publish(ctx, e); err != nil {
				return err
			}
		}
		for i := range steps {
			for _, subject := range []string{"left", "right"} {
				if err := s.publish(ctx, event("alpha", "step", fmt.Sprintf("%s-%02d", subject, i), subject, nil)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	s.check("a source can't publish as another", func() error {
		err := s.PublishAs(ctx, "alpha", event("beta", "made", "stolen-1", "thing-1", nil))
		if err == nil {
			return errors.New("alpha's identity published an event as beta")
		}
		s.log("alpha was refused with: %v", err)
		return s.Forge(ctx, "alpha", event("beta", "made", "forged-1", "thing-1", nil))
	})
	quiet := time.Now().Add(s.Quiet)

	s.check("delivers the whole event", func() error { return s.arrives(ctx, "hook", whole) })
	s.check("maps the payload", func() error {
		return s.arrives(ctx, "hook", map[string]any{
			"id": "sold-1", "email": "a@example.com", "ref": "c-1", "tags": []string{"only"}, "price": 12.5, "big": big,
			"skus": []string{"a", "b"}, "sizes": []int{1, 2, 3}, "only_sku": "c", // a path through a list reads each item
			"kind": "sale", "percent": "100%}", "count": 5, "flag": true,
		})
	})
	s.check("delivers from each source", func() error { return s.waitFor(ctx, "hook", "beta-1") })
	s.check("retries, then dead-letters", func() error {
		return s.eventually(ctx, func() error {
			dead, err := s.DeadLetters(ctx, "refused")
			if err != nil {
				return err
			}
			if len(dead) != 1 || dead[0] != (DeadLetter{"whole-1", 3}) {
				return fmt.Errorf("want whole-1 dead-lettered after 3 attempts, got %+v", dead)
			}
			return nil
		})
	})
	if s.can("ordering") {
		s.check("keeps each subject in order", func() error { return s.eventually(ctx, func() error { return s.inOrder(ctx) }) })
	}
	s.check("doesn't deliver what it shouldn't", func() error {
		if err := pause.For(ctx, time.Until(quiet)); err != nil {
			return err
		}
		return s.absent(ctx, "ignored-1", "later-1", "stolen-1", "forged-1")
	})
}

// changes edits one subscription and turns another on.
func (s *suite) changes(ctx context.Context) {
	s.route("mapped").Payload = map[string]any{"id": "$.id", "version": 2}
	s.route("paused").Enabled = true
	if !s.check("applies a change", func() error {
		if err := s.apply(ctx); err != nil {
			return err
		}
		return s.expectNoChanges(ctx)
	}) {
		return
	}
	s.check("uses a new payload", func() error {
		// A cloud can take a moment to switch over, so keep publishing until it has.
		n := 0
		return s.eventually(ctx, func() error {
			n++
			id := fmt.Sprint("sold-again-", n)
			if err := s.publish(ctx, event("alpha", "sold", id, "thing-1", nil)); err != nil {
				return err
			}
			if err := s.waitFor(ctx, "hook", id); err != nil {
				return err
			}
			return s.received(ctx, "hook", map[string]any{"id": id, "version": 2})
		})
	})
	s.check("starts a re-enabled subscription from now", func() error {
		if err := s.publish(ctx, event("alpha", "later", "later-2", "thing-1", nil)); err != nil {
			return err
		}
		if err := s.waitFor(ctx, "hook", "later-2"); err != nil {
			return err
		}
		return s.absent(ctx, "later-1")
	})
}

// moves changes a subscription's destination while events are being published.
func (s *suite) moves(ctx context.Context) {
	hook := s.route("whole").Destination
	s.route("moving").Destination, s.route("moving").Ordered = hook, false
	s.check("misses nothing when a destination changes", func() error {
		stop, stopped := make(chan struct{}), make(chan error, 1)
		var sent []string
		go func() {
			for i := 0; ; i++ {
				id := fmt.Sprintf("moving-%03d", i)
				if err := s.publish(ctx, event("alpha", "moving", id, id, nil)); err != nil {
					stopped <- err
					return
				}
				sent = append(sent, id)
				select {
				case <-stop:
					stopped <- nil
					return
				case <-time.After(s.Poll / 5):
				}
			}
		}()
		err := s.apply(ctx)
		close(stop)
		if err := errors.Join(err, <-stopped); err != nil {
			return err
		}
		last := event("alpha", "moving", "moving-last", "moving-last", nil)
		if err := s.publish(ctx, last); err != nil {
			return err
		}
		return s.eventually(ctx, func() error {
			ledger, err := s.ids(ctx, "ledger")
			if err != nil {
				return err
			}
			hook, err := s.ids(ctx, "hook")
			if err != nil {
				return err
			}
			var missing []string
			for _, id := range sent {
				if !slices.Contains(ledger, id) && !slices.Contains(hook, id) {
					missing = append(missing, id)
				}
			}
			if len(missing) > 0 {
				return fmt.Errorf("%d of %d events went missing: %s", len(missing), len(sent), strings.Join(missing, ", "))
			}
			if !slices.Contains(hook, last.ID) {
				return errors.New("an event published after the change didn't go to the new destination")
			}
			return nil
		})
	})
}

func event(source, eventType, id, subject string, data any) busker.Event {
	e, err := busker.NewEvent(source, eventType, subject, data)
	if err != nil {
		panic(err) // the suite only makes valid events
	}
	e.ID = id
	return e
}

// publish retries a source's first event, because new permissions can take a while to work.
func (s *suite) publish(ctx context.Context, e busker.Event) error {
	if s.ready[e.Source] {
		return s.PublishAs(ctx, e.Source, e)
	}
	err := s.eventually(ctx, func() error { return s.PublishAs(ctx, e.Source, e) })
	s.ready[e.Source] = err == nil
	return err
}

func (s *suite) apply(ctx context.Context) error {
	plan, err := s.Module().Plan(ctx, s.broker)
	if err != nil {
		return err
	}
	return s.Module().Apply(ctx, s.broker, plan)
}

func (s *suite) expectNoChanges(ctx context.Context) error {
	plan, err := s.Module().Plan(ctx, s.broker)
	if err != nil {
		return err
	}
	var out []string
	for _, c := range plan.Changes {
		out = append(out, fmt.Sprintf("%s %s %s %v", c.Action, c.Resource().Kind, c.Resource().Name, c.Fields))
	}
	if len(out) > 0 {
		return fmt.Errorf("still wants to %s", strings.Join(out, ", "))
	}
	return nil
}

// eventually repeats a check until it passes or time runs out.
func (s *suite) eventually(ctx context.Context, do func() error) error {
	deadline := time.Now().Add(s.Arrive)
	for {
		err := do()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		if err := pause.For(ctx, s.Poll); err != nil {
			return err
		}
	}
}

// arrives waits for a body that's the same JSON as want.
func (s *suite) arrives(ctx context.Context, destination string, want any) error {
	return s.eventually(ctx, func() error { return s.received(ctx, destination, want) })
}

func (s *suite) received(ctx context.Context, destination string, want any) error {
	raw, err := json.Marshal(want)
	if err != nil {
		return err
	}
	bodies, err := s.Received(ctx, destination)
	if err != nil {
		return err
	}
	for _, b := range bodies {
		if sameJSON(b, raw) {
			return nil
		}
	}
	id := idOf(raw)
	for _, b := range bodies {
		if idOf(b) == id {
			return fmt.Errorf("%s got\n  %s\nand not\n  %s", destination, b, raw)
		}
	}
	return fmt.Errorf("%s never got %s", destination, raw)
}

func (s *suite) waitFor(ctx context.Context, destination, id string) error {
	return s.eventually(ctx, func() error {
		ids, err := s.ids(ctx, destination)
		if err == nil && !slices.Contains(ids, id) {
			return fmt.Errorf("%s never got event %s", destination, id)
		}
		return err
	})
}

func (s *suite) absent(ctx context.Context, unwanted ...string) error {
	for _, destination := range []string{"hook", "ledger"} {
		ids, err := s.ids(ctx, destination)
		if err != nil {
			return err
		}
		for _, id := range unwanted {
			if slices.Contains(ids, id) {
				return fmt.Errorf("%s got event %s", destination, id)
			}
		}
	}
	return nil
}

func (s *suite) ids(ctx context.Context, destination string) ([]string, error) {
	bodies, err := s.Received(ctx, destination)
	var out []string
	for _, b := range bodies {
		out = append(out, idOf(b))
	}
	return out, err
}

// inOrder checks both subjects arrived complete and in order. Repeats are allowed.
func (s *suite) inOrder(ctx context.Context) error {
	ids, err := s.ids(ctx, "ledger")
	if err != nil {
		return err
	}
	for _, subject := range []string{"left", "right"} {
		var got []string
		for _, id := range ids {
			if strings.HasPrefix(id, subject+"-") && !slices.Contains(got, id) {
				got = append(got, id)
			}
		}
		if len(got) != steps || !slices.IsSorted(got) {
			return fmt.Errorf("want %d events for %s in order, got %d: %v", steps, subject, len(got), got)
		}
	}
	return nil
}

func idOf(body []byte) string {
	var out struct{ ID string }
	if json.Unmarshal(body, &out) != nil {
		return ""
	}
	return out.ID
}

// sameJSON keeps numbers as text, so that a lost digit counts as a difference.
func sameJSON(a, b []byte) bool {
	x, errX := decode(a)
	y, errY := decode(b)
	return errX == nil && errY == nil && reflect.DeepEqual(x, y)
}

func decode(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var out any
	err := d.Decode(&out)
	return out, err
}
