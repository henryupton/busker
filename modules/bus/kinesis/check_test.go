package kinesis

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/henryupton/busker"
)

func TestCheck(t *testing.T) {
	tests := []struct {
		name   string
		change func(b *busker.Broker)
		want   string
	}{
		{"valid", func(*busker.Broker) {}, ""},
		{"no auth", func(b *busker.Broker) { b.Routes[0].Destination.Endpoint.Secret = "" }, ""},
		{"retention", func(b *busker.Broker) { b.Bus.RetentionDays = 366 }, `bus: Kinesis keeps events for 365 days at most`},
		{"attempts", func(b *busker.Broker) { b.Routes[0].Attempts = 21 }, `subscription "crm-invoice-paid": attempts can be 20 at most on Kinesis`},
		{"unordered to a FIFO queue", func(b *busker.Broker) { b.Routes[1].Ordered = false },
			`subscription "ledger-all": destination "ledger" is a FIFO queue, so set ordered: true`},
		{"unknown secret store", func(b *busker.Broker) { b.Routes[0].Destination.Endpoint.Secret = "vault:crm" },
			`subscription "crm-invoice-paid": destination "crm": secret store "vault" isn't built into this busker`},
		{"a secret in Google Cloud", func(b *busker.Broker) { b.Routes[0].Destination.Endpoint.Secret = "gcp-secretmanager:crm" },
			`subscription "crm-invoice-paid": destination "crm": the worker runs in AWS, so it can't read a secret from Google Cloud`},
		{"another account without a key", func(b *busker.Broker) {
			b.Bus.With = json.RawMessage(`{"region":"ap-southeast-2","account_id":"111111111111"}`)
		},
			`source "orders": its role is in another AWS account, so the bus needs kms_key_arn`},
		{"too many event types", func(b *busker.Broker) {
			for i := range 300 {
				b.Routes[1].Types = append(b.Routes[1].Types, fmt.Sprintf("event_type_%03d", i))
			}
		}, `subscription "ledger-all": its event types need a filter of 5140 bytes, and Lambda allows 4096. Use events: "*" or split it up`},
		{"twenty subscriptions", func(b *busker.Broker) { addRoutes(b, 18) }, ""},
		{"too many subscriptions", func(b *busker.Broker) { addRoutes(b, 19) }, `source "billing": 21 subscriptions read it, and Kinesis allows 20`},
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

func addRoutes(b *busker.Broker, n int) {
	for i := range n {
		r := b.Routes[0]
		r.Name = fmt.Sprint("copy-", i)
		b.Routes = append(b.Routes, r)
	}
}

// The longest delivery has to fit in one run, or an event could never be given up on.
func TestTheMostAttemptsFitInOneRun(t *testing.T) {
	longest := busker.Route{Attempts: maxAttempts}.LongestDelivery()
	if longest.Seconds() > functionTimeout-60 {
		t.Errorf("%d attempts can take %v, and a run is %d seconds", maxAttempts, longest, functionTimeout)
	}
}

func TestConfig(t *testing.T) {
	for with, want := range map[string]string{
		`{"region":"ap-southeast-2","account_id":"111111111111"}`:                                 "",
		`{"region":"ap-southeast-2","account_id":"111111111111","kms_key_arn":"` + testKey + `"}`: "",
		`{"region":"us-east-1","account_id":"111111111111","kms_key_arn":"` + testKey + `"}`:      "with: kms_key_arn must be in the same Region",
		`{"region":"us-east-1","account_id":"111111111111","kms_key_arn":"alias/mine"}`:           "isn't a KMS key's ARN",
		`{"account_id":"111111111111"}`:                                                           "region is required",
	} {
		b := example()
		b.Bus.With = json.RawMessage(with)
		b.Sources = b.Sources[:1]
		errs := Bus{}.Check(b)
		if want == "" && len(errs) > 0 || want != "" && (len(errs) != 1 || !strings.Contains(errs[0].Error(), want)) {
			t.Errorf("%s: got %v", with, errs)
		}
	}
}
