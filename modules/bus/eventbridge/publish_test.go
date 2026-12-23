package eventbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
)

func event(t *testing.T, id, subject string, data any) busker.Event {
	t.Helper()
	e, err := busker.NewEvent("billing", "invoice_paid", subject, data)
	if err != nil {
		t.Fatal(err)
	}
	e.ID = id
	return e
}

func TestEntry(t *testing.T) {
	e := event(t, "e1", "inv-1", map[string]any{"note": "a<b"})
	got, err := entry(e)
	if err != nil {
		t.Fatal(err)
	}
	var back busker.Event
	if err := json.Unmarshal(got.Data, &back); err != nil || back.ID != "e1" || back.Subject != "inv-1" {
		t.Errorf("data: %s, %v", got.Data, err)
	}
	if !reflect.DeepEqual(got.Metadata, map[string]string{"ce-source": "billing", "ce-type": "invoice_paid"}) {
		t.Errorf("metadata: %v", got.Metadata)
	}
	if s := got.SystemMetadata; *s.ContentType != "application/json" || *s.EventGroupId != "billing/inv-1" || *s.DeduplicationId != "billing/e1" {
		t.Errorf("system metadata: %s, %s, %s", *s.ContentType, *s.EventGroupId, *s.DeduplicationId)
	}
}

func TestSafeID(t *testing.T) {
	if got := safeID("billing/inv-1"); got != "billing/inv-1" {
		t.Errorf("got %s", got)
	}
	// SQS allows 128 characters, and no spaces or accents, in a message group.
	for _, id := range []string{"billing/" + strings.Repeat("x", 121), "billing/two words", "billing/café"} {
		if got := safeID(id); len(got) != 64 || got == safeID(id+"2") {
			t.Errorf("%s: got %s", id, got)
		}
	}
	if id := "billing/" + strings.Repeat("x", 120); safeID(id) != id {
		t.Error("128 characters should be left alone")
	}
}

// fakeBus answers each entry with a code from fail, once for each time it's listed.
type fakeBus struct {
	fail     map[string][]string
	requests [][]string
}

func (f *fakeBus) PutRawEvents(_ context.Context, in *eventbridgev2.PutRawEventsInput, _ ...func(*eventbridgev2.Options)) (*eventbridgev2.PutRawEventsOutput, error) {
	out := &eventbridgev2.PutRawEventsOutput{}
	var ids []string
	for _, e := range in.Entries {
		id := strings.TrimPrefix(*e.SystemMetadata.DeduplicationId, "billing/")
		ids = append(ids, id)
		if codes := f.fail[id]; len(codes) > 0 {
			f.fail[id] = codes[1:]
			out.Entries = append(out.Entries, types.PutRawEventsResultEntry{ErrorCode: &codes[0], ErrorMessage: aws.String("no")})
			continue
		}
		out.Entries = append(out.Entries, types.PutRawEventsResultEntry{SuccessCode: types.SuccessCodeDeduplicated})
	}
	f.requests = append(f.requests, ids)
	return out, nil
}

func TestPublish(t *testing.T) {
	a1, a2, b1 := event(t, "a1", "a", 1), event(t, "a2", "a", 1), event(t, "b1", "b", 1)
	tests := []struct {
		name   string
		fail   map[string][]string
		events []busker.Event
		want   [][]string
		err    string
	}{
		{"one of each subject per request", nil, []busker.Event{a1, a2, b1}, [][]string{{"a1", "b1"}, {"a2"}}, ""},
		{"a throttled event holds back its subject", map[string][]string{"a1": {"Throttling"}}, []busker.Event{a1, a2, b1}, [][]string{{"a1", "b1"}, {"a1"}, {"a2"}}, ""},
		{"an invalid event isn't retried", map[string][]string{"a1": {"ValidationError"}}, []busker.Event{a1, a2}, [][]string{{"a1"}, {"a2"}}, "event a1: ValidationError: no"},
		{"nothing", nil, nil, nil, ""},
		{"checked before sending", nil, []busker.Event{a1, {}}, nil, "event: specversion must be 1.0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bus := &fakeBus{fail: tt.fail}
			err := publisher{bus, "arn", 3}.Publish(context.Background(), tt.events...)
			if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
				t.Errorf("got error %v, want %q", err, tt.err)
			}
			if !reflect.DeepEqual(bus.requests, tt.want) {
				t.Errorf("sent %v, want %v", bus.requests, tt.want)
			}
		})
	}
}

func TestPublishGivesUp(t *testing.T) {
	bus := &fakeBus{fail: map[string][]string{"a1": {"Throttling", "Throttling", "Throttling", "Throttling"}}}
	err := publisher{bus, "arn", 3}.Publish(context.Background(), event(t, "a1", "a", 1), event(t, "a2", "a", 1))
	want := "event a1: Throttling: no\nevent a2: not sent, because an earlier event with the same subject failed"
	if err == nil || err.Error() != want || len(bus.requests) != 4 {
		t.Errorf("got %v after %v", err, bus.requests)
	}
}

func TestPublishBatches(t *testing.T) {
	var many []busker.Event
	for i := range 250 {
		many = append(many, event(t, fmt.Sprint("e", i), fmt.Sprint("s", i), 1))
	}
	bus := &fakeBus{}
	if err := (publisher{bus, "arn", 3}).Publish(context.Background(), many...); err != nil {
		t.Fatal(err)
	}
	if len(bus.requests) != 3 || len(bus.requests[0]) != 100 || len(bus.requests[2]) != 50 {
		t.Errorf("250 events made %d requests", len(bus.requests))
	}

	big := strings.Repeat("x", 600_000)
	bus = &fakeBus{}
	if err := (publisher{bus, "arn", 3}).Publish(context.Background(), event(t, "a", "a", big), event(t, "b", "b", big)); err != nil {
		t.Fatal(err)
	}
	if len(bus.requests) != 2 {
		t.Errorf("two 600 KB events went in %d request", len(bus.requests))
	}
	bus = &fakeBus{}
	err := publisher{bus, "arn", 3}.Publish(context.Background(), event(t, "a", "a", big+big))
	if err == nil || !strings.Contains(err.Error(), "event a: it's 1200") || len(bus.requests) > 0 {
		t.Errorf("got %v", err)
	}
}
