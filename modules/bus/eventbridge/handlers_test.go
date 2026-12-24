package eventbridge

import (
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

func offline() *session {
	return &session{Scope: awskit.Scope{Region: "ap-southeast-2", Account: "111111111111", Deployment: "prod"}}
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
		spec, err := kit.SpecOf[subscriberSpec](r)
		if err != nil {
			t.Fatal(err)
		}
		target := spec.Target
		if spec.Port == "http" {
			target = h.ARN("events", "api-destination/"+spec.Target+"/0123")
		}
		set, err := h.settings(spec, target)
		if err != nil {
			t.Fatal(err)
		}
		back := h.parse(set, spec.Bus)
		back.Labels = spec.Labels
		if plan := reconcile.Diff([]busker.Resource{r}, []busker.Resource{kit.Resource(r.Kind, r.Name, back)}); len(plan.Changes) > 0 {
			t.Errorf("%s: %v differ\nwant %+v\ngot  %+v", r.Name, plan.Changes[0].Fields, spec, back)
		}
	}
}

func TestSubscriberDrift(t *testing.T) {
	h := subscriberHandler{offline()}
	spec, err := kit.SpecOf[subscriberSpec](ofKind(t, "subscriber")[1]) // ordered, to a FIFO queue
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
		spec, err := kit.SpecOf[deliveryRoleSpec](r)
		if err != nil {
			t.Fatal(err)
		}
		if got := h.parse(h.document(spec)); got != spec {
			t.Errorf("got %+v, want %+v", got, spec)
		}
	}
}

func TestPublishPolicyReadsBack(t *testing.T) {
	doc := offline().publishDocument("busker-prod--bus", []string{"billing", "shop"})
	bus, sources := readPublishDocument(awskit.ReadDocument(doc))
	if bus != "busker-prod--bus" || !reflect.DeepEqual(sources, []string{"billing", "shop"}) {
		t.Errorf("got %s, %v", bus, sources)
	}
	if bus, sources := readPublishDocument(nil); bus != "" || sources != nil {
		t.Errorf("an empty policy read as %s, %v", bus, sources)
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
