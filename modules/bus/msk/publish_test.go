package msk

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/henryupton/busker"
)

// fakeKafka answers in reverse, because a real client doesn't keep the order either.
type fakeKafka struct {
	unreachable error
	refuse      map[string]error // by event ID
	requests    []string
	closed      int
}

func (f *fakeKafka) Ping(context.Context) error { return f.unreachable }
func (f *fakeKafka) Close()                     { f.closed++ }

func (f *fakeKafka) ProduceSync(_ context.Context, records ...*kgo.Record) (out kgo.ProduceResults) {
	request := ""
	for _, r := range records {
		var e busker.Event
		if err := json.Unmarshal(r.Value, &e); err != nil {
			panic(err)
		}
		request += " " + r.Topic + "/" + string(r.Key) + "/" + e.ID
		out = append(out, kgo.ProduceResult{Record: r, Err: f.refuse[e.ID]})
	}
	f.requests = append(f.requests, strings.TrimSpace(request))
	slices.Reverse(out)
	return out
}

func event(t *testing.T, source, id, subject string, data any) busker.Event {
	t.Helper()
	e, err := busker.NewEvent(source, "made", subject, data)
	if err != nil {
		t.Fatal(err)
	}
	e.ID = id
	return e
}

func TestPublish(t *testing.T) {
	ctx := context.Background()
	f := &fakeKafka{refuse: map[string]error{"b1": kerr.TopicAuthorizationFailed}}
	connected := 0
	p := &Publisher{deployment: "prod", connect: func() (producer, error) { connected++; return f, nil }}
	err := p.Publish(ctx, event(t, "billing", "a1", "a", 1), event(t, "billing", "b1", "b", 1), event(t, "orders", "o1", "a", 1), event(t, "billing", "a2", "a", 1), event(t, "billing", "b2", "b", 1))
	if err == nil || err.Error() != "event b1: TOPIC_AUTHORIZATION_FAILED: Not authorized to access topics: [Topic authorization failed.]\nevent b2: not sent, because an earlier event with the same subject failed" {
		t.Errorf("got %v", err)
	}
	want := []string{
		"busker-prod--billing/a/a1 busker-prod--billing/b/b1 busker-prod--orders/a/o1",
		"busker-prod--billing/a/a2", // it waits for a1, in case that fails
	}
	if !reflect.DeepEqual(f.requests, want) {
		t.Errorf("sent %q\nwant %q", f.requests, want)
	}

	f.requests = nil
	if err := p.Publish(ctx, event(t, "billing", "big", "a", strings.Repeat("x", 1_000_000))); err == nil || !strings.Contains(err.Error(), "Kafka allows 1000000") || f.requests != nil {
		t.Errorf("got %v after %v", err, f.requests)
	}
	p.Close()
	p.Close()
	if connected != 1 || f.closed != 1 {
		t.Errorf("connected %d times and closed %d", connected, f.closed)
	}
}

func TestUnreachableBrokers(t *testing.T) {
	f := &fakeKafka{unreachable: errors.New("i/o timeout")}
	p := &Publisher{deployment: "prod", connect: func() (producer, error) { return f, nil }}
	err := p.Publish(context.Background(), event(t, "billing", "a1", "a", 1))
	if err == nil || !strings.HasPrefix(err.Error(), "couldn't connect to the brokers") || f.closed != 1 || f.requests != nil {
		t.Errorf("got %v", err)
	}
}
