package eventbridge

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/henryupton/busker"
)

var update = flag.Bool("update", false, "rewrite the saved expected output")

func example() busker.Broker {
	role := func(account, name string) busker.Principal {
		return busker.Principal{Kind: "aws-iam", ID: "arn:aws:iam::" + account + ":role/" + name}
	}
	crm := busker.Destination{Name: "crm", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{
		Port: "http", Address: "https://crm.example.com/events", AuthHeader: "Api-Key", Secret: "aws-secretsmanager:crm/api-key", MaxPerSecond: 50,
	}}
	queue := busker.Destination{Name: "ledger", Driver: "aws-sqs", Enabled: true, Endpoint: busker.Endpoint{
		Port: "aws-sqs", Address: "arn:aws:sqs:ap-southeast-2:111111111111:ledger.fifo",
	}}
	return busker.Broker{
		Bus: busker.Bus{
			Name: "prod", Driver: "eventbridge", RetentionDays: 7, With: json.RawMessage(`{"region":"ap-southeast-2","account_id":"111111111111"}`),
		},
		Sources: []busker.Source{
			{Name: "billing", Enabled: true, Principal: role("111111111111", "billing")},
			{Name: "orders", Enabled: true, Principal: role("222222222222", "orders")},
			{Name: "old", Enabled: false, Principal: role("111111111111", "old")},
		},
		Destinations: []busker.Destination{crm, queue},
		Routes: []busker.Route{
			{Name: "crm-invoice-paid", Enabled: true, Sources: []string{"billing"}, Types: []string{"invoice_paid"}, Destination: crm, Attempts: 5,
				Payload: map[string]any{"email": "$.data.customer.email", "event_name": "invoice_paid"}},
			{Name: "ledger-all", Enabled: true, Sources: []string{"billing", "orders"}, Destination: queue, Ordered: true, Attempts: 5},
			{Name: "paused", Enabled: false, Sources: []string{"billing"}, Destination: crm, Attempts: 5},
		},
	}
}

func TestResources(t *testing.T) {
	got, err := resources(example(), "111111111111")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	golden := filepath.Join("testdata", "resources.json")
	if *update {
		if err := os.WriteFile(golden, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw)+"\n" != string(want) {
		t.Errorf("resources differ from %s; rerun with -update and read the diff", golden)
	}
}

// The new subscriber has to exist before the old one goes, or events between the two are
// missed. A new name makes the plan a create and then a delete.
func TestChangingWhatAWSCannotUpdateRenamesTheSubscriber(t *testing.T) {
	last := func(change func(r *busker.Route)) string {
		b := example()
		change(&b.Routes[1])
		got, err := resources(b, "111111111111")
		if err != nil {
			t.Fatal(err)
		}
		return got[len(got)-1].Name
	}
	before := last(func(*busker.Route) {})
	if got := last(func(r *busker.Route) { r.Attempts, r.Types = 3, []string{"invoice_paid"} }); got != before {
		t.Errorf("attempts and types can be updated, but the name changed to %s", got)
	}
	for name, change := range map[string]func(r *busker.Route){
		"ordering":    func(r *busker.Route) { r.Ordered = false },
		"destination": func(r *busker.Route) { r.Destination = example().Destinations[0] },
	} {
		if last(change) == before {
			t.Errorf("changing the %s kept the name %s", name, before)
		}
	}
}

func TestDeliveryRoleIsRenamedWithItsSubscriber(t *testing.T) {
	names := func(b busker.Broker) (out []string) {
		got, err := resources(b, "111111111111")
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range got {
			if r.Kind == "delivery-role" {
				out = append(out, r.Name)
			}
		}
		return out
	}
	b := example()
	b.Routes[1].Destination, b.Routes[1].Ordered = b.Destinations[0], false
	if before, after := names(example()), names(b); before[0] != after[0] || before[1] == after[1] {
		t.Errorf("before %v, after %v", before, after)
	}
}

func TestTeardownWantsNothing(t *testing.T) {
	b := example()
	b.Teardown = true
	if got, err := resources(b, "111111111111"); err != nil || len(got) != 0 {
		t.Errorf("got %d resources, err %v", len(got), err)
	}
}

func TestExpression(t *testing.T) {
	got, err := expression(map[string]any{"id": "$.data.customer-id", "n": 5, "note": "100%}"})
	want := "{% {\"id\": $events.Data.`data`.`customer-id`, \"n\": 5, \"note\": \"100\\u0025}\"} %}"
	if err != nil || got != want {
		t.Errorf("got  %s\nwant %s (err %v)", got, want, err)
	}
}
