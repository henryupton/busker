package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const (
	busYML = `
bus:
  name: prod
  driver: eventbridge
  with:
    region: ap-southeast-2
`
	sourceYML = `
source:
  name: billing
  description: The billing service.
  driver: aws-iam
  with:
    role_arn: arn:aws:iam::111111111111:role/billing
  events:
  - type: invoice_paid
    description: A customer paid an invoice.
`
	destinationYML = `
destination:
  name: crm
  driver: http
  with:
    url: https://crm.example.com/events
    max_per_second: 50
  labels:
    tier: 2
`
	subscriptionYML = `
subscription:
  name: crm-invoice-paid
  source: billing
  events: [invoice_paid]
  destination: crm
  payload:
    email: $.data.customer.email
    event_name: invoice_paid
    amount: 5
`
)

func write(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestLoad(t *testing.T) {
	dir, errs := Load(write(t, map[string]string{
		"bus.yml":                            busYML,
		"sources/billing.yml":                sourceYML,
		"destinations/crm.yaml":              destinationYML, // both extensions are read
		"subscriptions/crm-invoice-paid.yml": subscriptionYML,
		"subscriptions/all.yml":              "subscription: {name: all, source: '*', events: '*', destination: crm, enabled: false, ordered: true, attempts: 3}",
		"sources/notes.txt":                  "ignored",
	}))
	if len(errs) > 0 {
		t.Fatal(errs)
	}

	if b := dir.Bus.Item; b.Name != "prod" || b.RetentionDays != 7 || string(b.With) != `{"region":"ap-southeast-2"}` {
		t.Errorf("bus: %+v with %s", b, b.With)
	}
	if s := dir.Sources[0]; s.Path != "sources/billing.yml" || !s.Item.Enabled || s.Item.Events[0].Type != "invoice_paid" {
		t.Errorf("source: %+v", s)
	}
	if d := dir.Destinations[0]; d.Path != "destinations/crm.yaml" || d.Item.Labels["tier"] != "2" || !strings.Contains(string(d.Item.With), `"max_per_second":50`) {
		t.Errorf("destination: %+v with %s", d, d.Item.With)
	}
	all, paid := dir.Subscriptions[0].Item, dir.Subscriptions[1].Item
	if all.Enabled || !all.Ordered || all.Attempts != 3 || all.Source != "*" || !reflect.DeepEqual(all.Events, []string{"*"}) {
		t.Errorf("wildcard subscription: %+v", all)
	}
	if !paid.Enabled || paid.Ordered || paid.Attempts != 5 || len(paid.Payload) != 3 {
		t.Errorf("subscription: %+v", paid)
	}
}

func TestLoadErrors(t *testing.T) {
	sub := func(rest string) string {
		return "subscription: {name: x, source: billing, events: [a], destination: crm" + rest + "}"
	}
	tests := []struct{ name, path, body, want string }{
		{"no bus", "bus.yml", "", `bus.yml: missing`},
		{"long bus name", "bus.yml", "bus: {name: aaaaaaaaaaaaaaaaaaaaa, driver: x}", `bus.yml: name can be at most 20 characters`},
		{"bad retention", "bus.yml", "bus: {name: prod, driver: x, retention: 7h}", `bus.yml: retention must be whole days, such as 7d`},
		{"no driver", "bus.yml", "bus: {name: prod}", `bus.yml: driver is required`},
		{"filename", "sources/billing.yml", "source: {name: bill, driver: x, events: [{type: a}]}", `sources/billing.yml: name "bill" doesn't match the filename`},
		{"double hyphen", "sources/a--b.yml", "source: {name: a--b, driver: x, events: [{type: a}]}", `sources/a--b.yml: name "a--b" can only use lowercase letters, digits and single hyphens`},
		{"no events", "sources/a.yml", "source: {name: a, driver: x}", `sources/a.yml: events is required`},
		{"repeated event", "sources/a.yml", "source: {name: a, driver: x, events: [{type: b}, {type: b}]}", `sources/a.yml: event "b" is listed twice`},
		{"unknown key", "destinations/crm.yml", "destination:\n  name: crm\n  driver: http\n  endpoit: x\n", `destinations/crm.yml: [4:3] unknown field "endpoit"`},
		{"not YAML", "destinations/crm.yml", "destination: [", `destinations/crm.yml: [1:14]`},
		{"wrong kind", "destinations/crm.yml", "source: {name: crm}", `destinations/crm.yml: [1:1] unknown field "source"`},
		{"empty file", "destinations/crm.yml", "\n", `destinations/crm.yml: the file is empty`},
		{"reserved label", "subscriptions/x.yml", sub(`, labels: {"busker:deployment": other}`), `subscriptions/x.yml: label "busker:deployment" is reserved for busker`},
		{"attempts", "subscriptions/x.yml", sub(", attempts: 0"), `subscriptions/x.yml: attempts must be a whole number between 1 and 100`},
		{"part of an attempt", "subscriptions/x.yml", sub(", attempts: 2.5"), `subscriptions/x.yml: attempts must be a whole number between 1 and 100`},
		{"payload list", "subscriptions/x.yml", sub(", payload: {a: [1]}"), `subscriptions/x.yml: payload "a" must be text, a number, true or false`},
		{"payload path", "subscriptions/x.yml", sub(`, payload: {a: "$.data[0]"}`), `subscriptions/x.yml: payload "a": "$.data[0]" isn't a dot path`},
		{"events text", "subscriptions/x.yml", "subscription: {name: x, source: billing, events: paid, destination: crm}", `subscriptions/x.yml: events must be a list, or "*"`},
		{"repeated subscription event", "subscriptions/x.yml", "subscription: {name: x, source: billing, events: [a, a], destination: crm}", `subscriptions/x.yml: event "a" is listed twice`},
		{"no destination", "subscriptions/x.yml", "subscription: {name: x, source: billing, events: [a]}", `subscriptions/x.yml: destination is required`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			files := map[string]string{"bus.yml": busYML}
			if tt.body == "" {
				delete(files, tt.path)
			} else {
				files[tt.path] = tt.body
			}
			_, errs := Load(write(t, files))
			if len(errs) != 1 || !strings.HasPrefix(errs[0].Error(), tt.want) {
				t.Errorf("got  %v\nwant %s", errs, tt.want)
			}
		})
	}
}

func TestLoadReportsEveryProblem(t *testing.T) {
	_, errs := Load(write(t, map[string]string{
		"bus.yml":               busYML,
		"sources/a.yml":         "source: {name: b, events: [{type: x}]}",
		"destinations/crm.yml":  destinationYML,
		"destinations/crm.yaml": destinationYML,
	}))
	want := []string{
		`sources/a.yml: name "b" doesn't match the filename`,
		`sources/a.yml: driver is required`,
		`destinations/crm.yml: "crm" is also defined in destinations/crm.yaml`,
	}
	var got []string
	for _, err := range errs {
		got = append(got, err.Error())
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}

func TestLoadMissingDirectory(t *testing.T) {
	if _, errs := Load(filepath.Join(t.TempDir(), "nope")); len(errs) != 1 || !strings.Contains(errs[0].Error(), "nope") {
		t.Errorf("got %v", errs)
	}
}
