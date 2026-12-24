package msk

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
	_ "github.com/henryupton/busker/modules/secret/gcpsecretmanager"
)

var update = flag.Bool("update", false, "rewrite the saved expected output")

const testCluster = "arn:aws:kafka:ap-southeast-2:111111111111:cluster/events/0123abcd-01"

func example() busker.Broker {
	role := func(account, name string) busker.Principal {
		return busker.Principal{Kind: "aws-iam", ID: "arn:aws:iam::" + account + ":role/" + name}
	}
	crm := busker.Destination{Name: "crm", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{
		Port: "http", Address: "https://crm.example.com/events", AuthHeader: "Api-Key", Secret: "aws-secretsmanager:crm/api-key",
	}}
	queue := busker.Destination{Name: "ledger", Driver: "aws-sqs", Enabled: true, Endpoint: busker.Endpoint{
		Port: "aws-sqs", Address: "arn:aws:sqs:ap-southeast-2:111111111111:ledger.fifo",
	}}
	return busker.Broker{
		Bus: busker.Bus{
			Name: "prod", Driver: "msk", RetentionDays: 7, Labels: map[string]string{"team": "platform"},
			With: json.RawMessage(`{"region":"ap-southeast-2","account_id":"111111111111","cluster_arn":"` + testCluster + `"}`),
		},
		Worker: busker.Worker{Version: "0.5.0"},
		Sources: []busker.Source{
			{Name: "billing", Enabled: true, Principal: role("111111111111", "billing"), Labels: map[string]string{"owner": "finance"}},
			{Name: "refunds", Enabled: true, Principal: role("111111111111", "billing")},
			{Name: "old", Enabled: false, Principal: role("111111111111", "old")},
		},
		Destinations: []busker.Destination{crm, queue},
		Routes: []busker.Route{
			{Name: "crm-invoice-paid", Enabled: true, Sources: []string{"billing"}, Types: []string{"invoice_paid"}, Destination: crm, Attempts: 5,
				Payload: map[string]any{"email": "$.data.customer.email", "event_name": "invoice_paid"}, Labels: map[string]string{"owner": "lifecycle"}},
			{Name: "ledger-all", Enabled: true, Sources: []string{"billing", "refunds"}, Destination: queue, Ordered: true, Attempts: 5},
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
		if r.Kind != "topic" && r.Kind != "queue" && r.Kind != "publish-policy" {
			t.Errorf("made %s %s", r.Kind, r.Name)
		}
	}
	b.Teardown = true
	if got, err := resources(b); err != nil || len(got) > 0 {
		t.Errorf("a teardown wants %v, %v", got, err)
	}
}
