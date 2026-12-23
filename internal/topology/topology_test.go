package topology

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"strings"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/config"
)

var update = flag.Bool("update", false, "rewrite the saved expected output")

func file[T any](item T) config.File[T] { return config.File[T]{Item: item} }

func page() Page {
	d := config.Dir{
		Bus: file(config.Bus{Name: "prod", Description: "The bus.", Driver: "nats", RetentionDays: 7}),
		Sources: []config.File[config.Source]{
			file(config.Source{Name: "billing", Description: "Billing.", Driver: "aws-iam", Enabled: true, Events: []config.EventType{{Type: "paid", Description: "Paid."}, {Type: "refunded"}}}),
			file(config.Source{Name: "shop", Driver: "token", Events: []config.EventType{{Type: "paid"}}}),
			file(config.Source{Name: "stock", Driver: "token", Enabled: true, Events: []config.EventType{{Type: "counted"}}}),
		},
		Destinations: []config.File[config.Destination]{
			file(config.Destination{Name: "crm", Driver: "http", Enabled: true, Labels: map[string]string{"owner": "sales"}}),
			file(config.Destination{Name: "old", Driver: "http"}),
		},
		Subscriptions: []config.File[config.Subscription]{
			file(config.Subscription{Name: "all", Source: "*", Events: []string{"*"}, Destination: "crm", Enabled: true, Attempts: 5}),
			file(config.Subscription{Name: "paid", Source: "*", Events: []string{"paid"}, Destination: "crm", Enabled: true, Ordered: true, Attempts: 3}),
			file(config.Subscription{Name: "retired", Source: "billing", Events: []string{"refunded"}, Destination: "old", Enabled: true, Attempts: 5}),
		},
	}
	crm := busker.Destination{Name: "crm", Enabled: true, Endpoint: busker.Endpoint{Address: "https://crm.example.com/events?token=hunter2"}}
	old := busker.Destination{Name: "old", Endpoint: busker.Endpoint{Address: "https://old.example.com"}}
	return Build(d, busker.Broker{
		Sources:      []busker.Source{{Principal: busker.Principal{ID: "role/billing"}}, {Principal: busker.Principal{ID: "shop"}}, {Principal: busker.Principal{ID: "stock"}}},
		Destinations: []busker.Destination{crm, old},
		Routes:       []busker.Route{{Destination: crm}, {Destination: crm}, {Destination: old}},
	})
}

func TestBuild(t *testing.T) {
	got, err := json.MarshalIndent(page(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	const golden = "testdata/page.json"
	if *update {
		if err := os.WriteFile(golden, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the page differs from %s; rerun with -update and read the diff. Got:\n%s", golden, got)
	}
}

func TestRender(t *testing.T) {
	p := page()
	p.Nodes[0].Description = "</script><script>alert(1)</script>/*__D3__*/"
	html, err := Render(p)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(html, "</script>"); n != 3 {
		t.Errorf("the page closes %d scripts, want its own 3", n)
	}
	if strings.Contains(html, "hunter2") {
		t.Error("the page shows a token from a URL's query")
	}
	for _, part := range []string{"d3js.org", `"name":"billing"`} {
		if !strings.Contains(html, part) {
			t.Errorf("the page doesn't contain %s", part)
		}
	}
}
