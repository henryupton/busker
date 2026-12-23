package eventbridge

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/henryupton/busker"
)

func TestCheck(t *testing.T) {
	queue := func(b *busker.Broker, arn string) {
		b.Destinations[1].Endpoint.Address, b.Routes[1].Destination.Endpoint.Address = arn, arn
	}
	tests := []struct {
		name   string
		change func(b *busker.Broker)
		want   string
	}{
		{"valid", func(*busker.Broker) {}, ""},
		{"ordered to a standard queue", func(b *busker.Broker) { queue(b, "arn:aws:sqs:ap-southeast-2:111111111111:ledger") },
			`subscription "ledger-all": ordered delivery needs a FIFO queue, and destination "ledger" isn't one`},
		{"unordered to a FIFO queue", func(b *busker.Broker) { b.Routes[1].Ordered = false },
			`subscription "ledger-all": destination "ledger" is a FIFO queue, so set ordered: true`},
		{"retention", func(b *busker.Broker) { b.Bus.RetentionDays = 366 },
			`bus: EventBridge keeps events for 365 days at most`},
		{"no auth", func(b *busker.Broker) {
			b.Destinations[0].Endpoint.AuthHeader, b.Destinations[0].Endpoint.Secret = "", ""
		},
			`destination "crm": EventBridge needs auth on an http destination`},
		{"another secret store", func(b *busker.Broker) { b.Destinations[0].Endpoint.Secret = "gcp-secret-manager:crm" },
			`destination "crm": EventBridge can only read secrets from aws-secretsmanager`},
		{"queue in another account", func(b *busker.Broker) { queue(b, "arn:aws:sqs:ap-southeast-2:222222222222:ledger.fifo") },
			`destination "ledger": the queue must be in the bus's own account and Region`},
		{"queue in another Region", func(b *busker.Broker) { queue(b, "arn:aws:sqs:us-east-1:111111111111:ledger.fifo") },
			`destination "ledger": the queue must be in the bus's own account and Region`},
		{"too many event types", func(b *busker.Broker) {
			for i := range 200 {
				b.Routes[1].Types = append(b.Routes[1].Types, fmt.Sprintf("event_type_%03d", i))
			}
		}, `subscription "ledger-all": its event types need a filter of 6868 bytes, and EventBridge allows 4096. Use events: "*" or split it up`},
		{"payload too big", func(b *busker.Broker) { b.Routes[0].Payload["note"] = strings.Repeat("x", 9000) },
			`subscription "crm-invoice-paid": payload is 9097 characters once converted, and EventBridge allows 8192`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := example()
			tt.change(&b)
			errs := Bus{}.Check(b)
			if tt.want == "" && len(errs) == 0 {
				return
			}
			if len(errs) != 1 || errs[0].Error() != tt.want {
				t.Errorf("got  %v\nwant %s", errs, tt.want)
			}
		})
	}
}

func TestConfig(t *testing.T) {
	tests := []struct{ with, err string }{
		{`{"region":"ap-southeast-2","account_id":"111111111111"}`, ""},
		{`{"account_id":"111111111111"}`, "region is required"},
		{`{"region":"Sydney","account_id":"111111111111"}`, `region "Sydney" isn't an AWS Region`},
		{`{"region":"ap-southeast-2"}`, "account_id is required"},
		{`{"region":"ap-southeast-2","account_id":"1111"}`, "account_id must be 12 digits, in quotes"},
		{`{"region":"ap-southeast-2","account_id":111111111111}`, `"account_id" can't be a number`},
	}
	for _, tt := range tests {
		err := Bus{}.Describe().Check(json.RawMessage(tt.with))
		if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
			t.Errorf("%s: got %v, want %q", tt.with, err, tt.err)
		}
	}
}
