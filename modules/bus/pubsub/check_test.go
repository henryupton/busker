package pubsub

import (
	"encoding/json"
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
		{"no project", func(b *busker.Broker) { b.Bus.With = json.RawMessage(`{"region":"us-central1"}`) }, `bus: with: project is required`},
		{"retention", func(b *busker.Broker) { b.Bus.RetentionDays = 32 }, `bus: Pub/Sub keeps events for 31 days at most`},
		{"attempts", func(b *busker.Broker) { b.Routes[0].Attempts = 21 }, `subscription "crm-invoice-paid": attempts can be 20 at most on Pub/Sub`},
		{"unknown secret store", func(b *busker.Broker) { b.Routes[0].Destination.Endpoint.Secret = "vault:crm" },
			`subscription "crm-invoice-paid": destination "crm": secret store "vault" isn't built into this busker`},
		{"a secret in AWS", func(b *busker.Broker) { b.Routes[0].Destination.Endpoint.Secret = "aws-secretsmanager:crm" },
			`subscription "crm-invoice-paid": destination "crm": the worker runs in Google Cloud, so it can't read a secret from AWS`},
		{"bus label", func(b *busker.Broker) { b.Bus.Labels["team"] = "Platform" }, `bus: label team: "Platform": Google Cloud only allows lower-case letters, digits, _ and - in a label, and 63 characters`},
		{"source label", func(b *busker.Broker) { b.Sources[0].Labels = map[string]string{"busker-deployment": "x"} }, `source "billing": label "busker-deployment" is busker's own`},
		{"long name", func(b *busker.Broker) { b.Routes[0].Name = strings.Repeat("x", 240) },
			`subscription "` + strings.Repeat("x", 240) + `": its name and source "billing"'s make a name of 273 characters, and Pub/Sub allows 255`},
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

func TestTheMostAttemptsFitInOneRequest(t *testing.T) {
	if longest := (busker.Route{Attempts: maxAttempts}).LongestDelivery(); longest+toDeadLetter > pushTimeout {
		t.Errorf("%d attempts can take %v, and Pub/Sub waits %v", maxAttempts, longest, pushTimeout)
	}
}

func TestPorts(t *testing.T) {
	if got := (Bus{}).Describe().Ports; strings.Join(got, " ") != "http" {
		t.Errorf("got %v", got)
	}
}
