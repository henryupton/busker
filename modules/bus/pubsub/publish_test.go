package pubsub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/api/pubsub/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
)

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
	var requests []string
	var fail error
	p := publisher{gcpkit.Scope{Project: "my-project", Region: "us-central1", Deployment: "prod"}, func(_ context.Context, topic string, batch []*pubsub.PubsubMessage) error {
		request := topic + ":"
		for _, m := range batch {
			raw, err := base64.StdEncoding.DecodeString(m.Data)
			if err != nil {
				return err
			}
			var e busker.Event
			if err := json.Unmarshal(raw, &e); err != nil {
				return err
			}
			request += " " + e.ID + "@" + m.OrderingKey
		}
		requests = append(requests, request)
		return fail
	}}
	ctx := context.Background()
	long := orderingKey(strings.Repeat("é", 513))
	if len(long) != 64 {
		t.Errorf("got ordering key %s", long)
	}
	err := p.Publish(ctx, event(t, "billing", "a1", "a", 1), event(t, "orders", "o1", "a", 1), event(t, "billing", "b1", strings.Repeat("é", 513), 1), event(t, "billing", "a2", "a", 1))
	want := []string{
		"projects/my-project/topics/busker-prod--billing: a1@a b1@" + long,
		"projects/my-project/topics/busker-prod--billing: a2@a",
		"projects/my-project/topics/busker-prod--orders: o1@a",
	}
	if err != nil || !reflect.DeepEqual(requests, want) {
		t.Errorf("sent %q, %v\nwant %q", requests, err, want)
	}
	requests = nil
	if err := p.Publish(ctx, event(t, "billing", "big", "a", strings.Repeat("x", maxPublish))); err == nil || !strings.Contains(err.Error(), "Pub/Sub allows") || requests != nil {
		t.Errorf("got %v after %v", err, requests)
	}
	fail = errors.New("denied")
	if err := p.Publish(ctx, event(t, "billing", "a1", "a", 1), event(t, "billing", "a2", "a", 1)); err == nil || !strings.Contains(err.Error(), "2 events weren't published, starting with a1: denied") {
		t.Errorf("got %v", err)
	}
}
