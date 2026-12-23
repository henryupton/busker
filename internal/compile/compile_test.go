package compile

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/config"
	"github.com/henryupton/busker/internal/fake"
)

func init() {
	busker.RegisterBus("fake", fake.Bus{})
	busker.RegisterBus("capable", fake.Bus{Capabilities: []string{"ordering", "rate-limit"}})
	busker.RegisterBus("picky", fake.Bus{Problems: []error{errors.New("bus: too picky")}})
	busker.RegisterSource("fake", fake.Source{Kind: "fake"})
	busker.RegisterSource("gcp", fake.Source{Kind: "gcp"})
	busker.RegisterDestination("fake", fake.Destination{Port: "http"})
	busker.RegisterDestination("sqs", fake.Destination{Port: "aws-sqs"})
}

// valid has two sources, one destination and one subscription.
func valid() config.Dir {
	return config.Dir{
		Bus: config.File[config.Bus]{Path: "bus.yml", Item: config.Bus{Name: "prod", Driver: "fake", RetentionDays: 7}},
		Sources: []config.File[config.Source]{
			{Path: "sources/billing.yml", Item: config.Source{Name: "billing", Driver: "fake", Enabled: true, Events: []config.EventType{{Type: "invoice_paid"}, {Type: "card_declined"}}}},
			{Path: "sources/orders.yml", Item: config.Source{Name: "orders", Driver: "fake", Enabled: true, Events: []config.EventType{{Type: "order_placed"}}}},
		},
		Destinations: []config.File[config.Destination]{
			{Path: "destinations/crm.yml", Item: config.Destination{Name: "crm", Driver: "fake", Enabled: true}},
		},
		Subscriptions: []config.File[config.Subscription]{
			{Path: "subscriptions/x.yml", Item: config.Subscription{Name: "x", Source: "billing", Events: []string{"invoice_paid"}, Destination: "crm", Enabled: true, Attempts: 5}},
		},
	}
}

func TestRoutes(t *testing.T) {
	tests := []struct {
		name    string
		change  func(d *config.Dir)
		enabled bool
		sources []string
		types   []string
	}{
		{"named source", func(*config.Dir) {}, true, []string{"billing"}, []string{"invoice_paid"}},
		{"any source", func(d *config.Dir) { d.Subscriptions[0].Item.Source = "*" }, true, []string{"billing", "orders"}, []string{"invoice_paid"}},
		{"any event", func(d *config.Dir) { d.Subscriptions[0].Item.Events = []string{"*"} }, true, []string{"billing"}, nil},
		{"types are sorted", func(d *config.Dir) { d.Subscriptions[0].Item.Events = []string{"invoice_paid", "card_declined"} }, true, []string{"billing"}, []string{"card_declined", "invoice_paid"}},
		{"subscription off", func(d *config.Dir) { d.Subscriptions[0].Item.Enabled = false }, false, []string{"billing"}, []string{"invoice_paid"}},
		{"destination off", func(d *config.Dir) { d.Destinations[0].Item.Enabled = false }, false, []string{"billing"}, []string{"invoice_paid"}},
		{"source off", func(d *config.Dir) { d.Sources[0].Item.Enabled = false }, false, nil, []string{"invoice_paid"}},
		{"any source with one off", func(d *config.Dir) {
			d.Sources[0].Item.Enabled = false
			d.Subscriptions[0].Item.Source = "*"
		}, true, []string{"orders"}, []string{"invoice_paid"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := valid()
			tt.change(&dir)
			b, errs := Compile(dir)
			if len(errs) > 0 {
				t.Fatal(errs)
			}
			r := b.Routes[0]
			if r.Enabled != tt.enabled || !reflect.DeepEqual(r.Sources, tt.sources) || !reflect.DeepEqual(r.Types, tt.types) {
				t.Errorf("enabled %v, sources %v, types %v", r.Enabled, r.Sources, r.Types)
			}
			if r.Destination.Endpoint != (busker.Endpoint{Port: "http", Address: "crm"}) {
				t.Errorf("endpoint: %+v", r.Destination.Endpoint)
			}
			if b.Sources[0].Principal != (busker.Principal{Kind: "fake", ID: "billing"}) {
				t.Errorf("principal: %+v", b.Sources[0].Principal)
			}
		})
	}
}

func TestErrors(t *testing.T) {
	tests := []struct {
		name   string
		change func(d *config.Dir)
		want   string
	}{
		{"unknown bus driver", func(d *config.Dir) { d.Bus.Item.Driver = "nats" }, `bus.yml: driver "nats" isn't built into this busker. It has: capable, fake, picky`},
		{"unknown source driver", func(d *config.Dir) { d.Sources[0].Item.Driver = "x" }, `sources/billing.yml: driver "x" isn't built into this busker. It has: fake, gcp`},
		{"unknown destination driver", func(d *config.Dir) { d.Destinations[0].Item.Driver = "x" }, `destinations/crm.yml: driver "x" isn't built into this busker. It has: fake, sqs`},
		{"missing destination", func(d *config.Dir) { d.Subscriptions[0].Item.Destination = "erp" }, `subscriptions/x.yml: destination "erp" has no file in destinations/`},
		{"missing source", func(d *config.Dir) { d.Subscriptions[0].Item.Source = "shop" }, `subscriptions/x.yml: source "shop" has no file in sources/`},
		{"undeclared event", func(d *config.Dir) { d.Subscriptions[0].Item.Events = []string{"refunded"} }, `subscriptions/x.yml: source "billing" doesn't declare event "refunded"`},
		{"event no source declares", func(d *config.Dir) {
			d.Subscriptions[0].Item.Source, d.Subscriptions[0].Item.Events = "*", []string{"refunded"}
		}, `subscriptions/x.yml: no source declares event "refunded"`},
		{"checked while off", func(d *config.Dir) {
			d.Subscriptions[0].Item.Enabled, d.Subscriptions[0].Item.Events = false, []string{"refunded"}
		}, `subscriptions/x.yml: source "billing" doesn't declare event "refunded"`},
		{"wrong principal", func(d *config.Dir) { d.Sources[1].Item.Driver = "gcp" }, `sources/orders.yml: driver "gcp" gives a "gcp" identity, which bus driver "fake" doesn't accept`},
		{"wrong port", func(d *config.Dir) { d.Destinations[0].Item.Driver = "sqs" }, `destinations/crm.yml: bus driver "fake" can't deliver to port "aws-sqs"`},
		{"ordering", func(d *config.Dir) { d.Subscriptions[0].Item.Ordered = true }, `subscriptions/x.yml: bus driver "fake" can't deliver in order`},
		{"rate limit", func(d *config.Dir) { d.Destinations[0].Item.With = json.RawMessage(`{"max_per_second":5}`) }, `destinations/crm.yml: bus driver "fake" can't limit delivery rate`},
		{"misspelt setting", func(d *config.Dir) { d.Sources[0].Item.With = json.RawMessage(`{"rol_arn":"x"}`) }, `sources/billing.yml: with: unknown field "rol_arn"`},
		{"wrong type of setting", func(d *config.Dir) { d.Destinations[0].Item.With = json.RawMessage(`{"max_per_second":"5"}`) }, `destinations/crm.yml: with: "max_per_second" can't be a string`},
		{"misspelt bus setting", func(d *config.Dir) { d.Bus.Item.With = json.RawMessage(`{"regoin":"x"}`) }, `bus.yml: with: unknown field "regoin"`},
		{"the bus's own checks", func(d *config.Dir) { d.Bus.Item.Driver = "picky" }, `bus: too picky`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := valid()
			tt.change(&dir)
			_, errs := Compile(dir)
			if len(errs) != 1 || errs[0].Error() != tt.want {
				t.Errorf("got  %v\nwant %s", errs, tt.want)
			}
		})
	}
}

func TestCapabilities(t *testing.T) {
	dir := valid()
	dir.Bus.Item.Driver = "capable"
	dir.Subscriptions[0].Item.Ordered = true
	dir.Destinations[0].Item.With = json.RawMessage(`{"max_per_second":5}`)
	b, errs := Compile(dir)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	if r := b.Routes[0]; !r.Ordered || r.Destination.Endpoint.MaxPerSecond != 5 {
		t.Errorf("route: %+v", r)
	}
}

func TestReportsEveryProblem(t *testing.T) {
	dir := valid()
	dir.Bus.Item.Driver = "nats"
	dir.Sources[0].Item.Driver = "x"
	dir.Subscriptions[0].Item.Destination = "erp"
	_, errs := Compile(dir)
	if len(errs) != 3 || !strings.HasPrefix(errs[2].Error(), "subscriptions/x.yml") {
		t.Errorf("got %v", errs)
	}
}
