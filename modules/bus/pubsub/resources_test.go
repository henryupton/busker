package pubsub

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/henryupton/busker"
	_ "github.com/henryupton/busker/modules/destination/awssqs"
	_ "github.com/henryupton/busker/modules/destination/http"
	_ "github.com/henryupton/busker/modules/secret/awssecretsmanager"
)

var update = flag.Bool("update", false, "rewrite the saved expected output")

func example() busker.Broker {
	account := func(name string) busker.Principal {
		return busker.Principal{Kind: "gcp-service-account", ID: name + "@my-project.iam.gserviceaccount.com"}
	}
	crm := busker.Destination{Name: "crm", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{
		Port: "http", Address: "https://crm.example.com/events", AuthHeader: "Api-Key", Secret: "gcp-secretmanager:crm-key",
	}}
	ledger := busker.Destination{Name: "ledger", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{Port: "http", Address: "https://ledger.example.com/events"}}
	return busker.Broker{
		Bus: busker.Bus{
			Name: "prod", Driver: "pubsub", RetentionDays: 7, Labels: map[string]string{"team": "platform"},
			With: json.RawMessage(`{"project":"my-project","region":"us-central1"}`),
		},
		Worker: busker.Worker{Version: "0.4.0"},
		Sources: []busker.Source{
			{Name: "billing", Enabled: true, Principal: account("billing"), Labels: map[string]string{"owner": "finance"}},
			{Name: "orders", Enabled: true, Principal: account("orders")},
			{Name: "old", Enabled: false, Principal: account("old")},
		},
		Destinations: []busker.Destination{crm, ledger},
		Routes: []busker.Route{
			{Name: "crm-invoice-paid", Enabled: true, Sources: []string{"billing"}, Types: []string{"invoice_paid"}, Destination: crm, Attempts: 5,
				Payload: map[string]any{"email": "$.data.customer.email", "event_name": "invoice_paid"}, Labels: map[string]string{"owner": "lifecycle"}},
			{Name: "ledger-all", Enabled: true, Sources: []string{"billing", "orders"}, Destination: ledger, Ordered: true, Attempts: 5},
			{Name: "paused", Enabled: false, Sources: []string{"billing"}, Destination: crm, Attempts: 5},
		},
	}
}

func TestResources(t *testing.T) {
	got, err := resources(example())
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

func TestNothingToDeliverNeedsNoWorker(t *testing.T) {
	b := example()
	for i := range b.Routes {
		b.Routes[i].Enabled = false
	}
	got, err := resources(b)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range got {
		if r.Kind != "topic" && r.Kind != "dead-letter" || r.Kind == "dead-letter" && r.Spec["publisher"] != "" {
			t.Errorf("made %s %s: %v", r.Kind, r.Name, r.Spec)
		}
	}
	b.Teardown = true
	if got, err := resources(b); err != nil || len(got) > 0 {
		t.Errorf("a teardown wants %v, %v", got, err)
	}
}

// The number of parts in a name is how List tells these apart.
func TestNames(t *testing.T) {
	for _, name := range []string{"dead", "ordered", "unordered"} { // nobody has to avoid busker's own words
		r := busker.Route{Name: name}
		sub := subscriptionName("prod", r, name)
		for n, full := range []string{topicName("prod", name), deadLetterName("prod", name), sub} {
			if p, ok := parts("prod", full); !ok || len(p) != n+1 {
				t.Errorf("%s has parts %v", full, p)
			}
		}
		if _, ok := parts("prod-eu", sub); ok {
			t.Errorf("%s belongs to another deployment", sub)
		}
		r.Ordered = true
		if other := subscriptionName("prod", r, name); twin(sub) != other || twin(other) != sub {
			t.Errorf("%s and %s should be twins, but got %s and %s", sub, other, twin(sub), twin(other))
		}
	}
	for _, dep := range []string{"p", "a-very-long-deployment-name-for-a-service-account"} {
		if id := accountID(dep); len(id) < 6 || len(id) > 30 {
			t.Errorf("%s has %d characters", id, len(id))
		}
	}
}
