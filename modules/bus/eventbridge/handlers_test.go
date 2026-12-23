package eventbridge

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/reconcile"
)

func offline() *session {
	return &session{region: "ap-southeast-2", account: "111111111111", deployment: "prod"}
}

func ofKind(t *testing.T, kind string) []busker.Resource {
	t.Helper()
	all, err := resources(example(), "111111111111")
	if err != nil {
		t.Fatal(err)
	}
	var out []busker.Resource
	for _, r := range all {
		if r.Kind == kind {
			out = append(out, r)
		}
	}
	return out
}

// What busker writes has to read back the same, or every plan shows a change.
func TestSubscriberSettingsReadBack(t *testing.T) {
	h := subscriberHandler{offline()}
	for _, r := range ofKind(t, "subscriber") {
		spec, err := specOf[subscriberSpec](r)
		if err != nil {
			t.Fatal(err)
		}
		target := spec.Target
		if spec.Port == "http" {
			target = h.arn("events", "api-destination/"+spec.Target+"/0123")
		}
		set, err := h.settings(spec, target)
		if err != nil {
			t.Fatal(err)
		}
		back := h.parse(set, spec.Bus)
		back.Labels = spec.Labels
		if plan := reconcile.Diff([]busker.Resource{r}, []busker.Resource{resource(r.Kind, r.Name, back)}); len(plan.Changes) > 0 {
			t.Errorf("%s: %v differ\nwant %+v\ngot  %+v", r.Name, plan.Changes[0].Fields, spec, back)
		}
	}
}

func TestSubscriberDrift(t *testing.T) {
	h := subscriberHandler{offline()}
	spec, err := specOf[subscriberSpec](ofKind(t, "subscriber")[1]) // ordered, to a FIFO queue
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		want   string
		change func(s *settings)
	}{
		{"", func(*settings) {}},
		{"state", func(s *settings) { s.State = types.SubscriberStateStopped }},
		{"batching", func(s *settings) { s.Batch.MaxBatchSize = aws.Int32(10) }},
		{"retry window", func(s *settings) { s.Retry.MaxEventAgeInSeconds = aws.Int32(300) }},
		{"queue parameters", func(s *settings) { s.SQS.MessageGroupId = aws.String("one") }},
		{"filter", func(s *settings) { s.Filter.Filters = s.Filter.Filters[:1] }}, // the body is no longer checked
		{"filter", func(s *settings) { s.Filter = nil }},
		{"transformer", func(s *settings) { s.Transform.Type = types.TransformerTypeWithMetadata }},
	}
	for _, tt := range tests {
		set, err := h.settings(spec, spec.Target)
		if err != nil {
			t.Fatal(err)
		}
		tt.change(&set)
		if got := h.parse(set, spec.Bus).Drift; got != tt.want {
			t.Errorf("got %q, want %q", got, tt.want)
		}
	}
}

func TestDeliveryRoleReadsBack(t *testing.T) {
	h := deliveryRoleHandler{offline()}
	for _, r := range ofKind(t, "delivery-role") {
		spec, err := specOf[deliveryRoleSpec](r)
		if err != nil {
			t.Fatal(err)
		}
		if got := h.parse(h.document(spec)); got != spec {
			t.Errorf("got %+v, want %+v", got, spec)
		}
	}
}

func TestPublishPolicyReadsBack(t *testing.T) {
	s := offline()
	doc := readDocument(publishDocument(s.busPattern("busker-prod--bus"), []string{"billing", "shop"}))
	if got := sourcesIn(doc[0]); !reflect.DeepEqual(got, []string{"billing", "shop"}) {
		t.Errorf("sources: %v", got)
	}
	if got := busInPattern(doc[0].Resource); got != "busker-prod--bus" {
		t.Errorf("bus: %s", got)
	}
}

func TestSameJSON(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{`{"a": ["x"], "b": 1}`, `{"b":1,"a":"x"}`, true},
		{`{"a": ["x", "y"]}`, `{"a":["y","x"]}`, false},
		{`{"a": "x"}`, `{"a":"y"}`, false},
		{``, ``, true},
		{``, `{}`, false},
	}
	for _, tt := range tests {
		if got := sameJSON(tt.a, tt.b); got != tt.want {
			t.Errorf("%s and %s: got %v", tt.a, tt.b, got)
		}
	}
}

func TestLabels(t *testing.T) {
	s := offline()
	got, err := s.labels("queue", "q", map[string]string{ownerTag: "prod", "team": "crm", "aws:cloudformation:stack-id": "x"})
	if err != nil || !reflect.DeepEqual(got, map[string]string{"team": "crm"}) {
		t.Errorf("got %v, %v", got, err)
	}
	for _, tags := range []map[string]string{nil, {ownerTag: "prod-eu"}} {
		if _, err := s.labels("queue", "q", tags); !errors.Is(err, reconcile.ErrNotOurs{Kind: "queue", Name: "q"}) {
			t.Errorf("%v: got %v", tags, err)
		}
	}
	set, remove := changedTags(map[string]string{"a": "1", "b": "2", "c": "3"}, map[string]string{"a": "1", "b": "x", "d": "4"})
	if !reflect.DeepEqual(set, map[string]string{"b": "x", "d": "4"}) || !reflect.DeepEqual(remove, []string{"c"}) {
		t.Errorf("set %v, remove %v", set, remove)
	}
}

func TestReport(t *testing.T) {
	const arn = "arn:aws:events:ap-southeast-2:111111111111:event-busv2/busker-prod--bus/0123"
	if got := report(arn, nil); got != "Publish to "+arn+"\n" {
		t.Errorf("got %q", got)
	}
	got := report(arn, map[string][]string{"arn:aws:iam::222222222222:role/orders": {"orders"}})
	for _, want := range []string{"other AWS accounts", "\narn:aws:iam::222222222222:role/orders\n", `"events:Metadata/ce-source":["orders"]`} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
}

func TestRetry(t *testing.T) {
	busy := errors.New("busy")
	calls := 0
	err := retry(context.Background(), time.Minute, func(err error) bool { return err == busy }, func() error {
		if calls++; calls < 2 {
			return busy
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Errorf("got %v after %d calls", err, calls)
	}
	calls = 0
	if err := retry(context.Background(), time.Minute, func(error) bool { return false }, func() error { calls++; return busy }); err != busy || calls != 1 {
		t.Errorf("an error that won't pass was tried %d times: %v", calls, err)
	}
	if err := retry(context.Background(), 0, func(error) bool { return true }, func() error { return busy }); err != busy {
		t.Errorf("got %v past the limit", err)
	}
}
