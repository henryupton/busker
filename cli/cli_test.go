package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/fake"
)

var log []string

func init() {
	bus := &busker.Resource{Kind: "bus", Name: "busker-prod--bus", HoldsData: true}
	sub := &busker.Resource{Kind: "subscriber", Name: "busker-prod--x--billing"}
	created := []busker.Change{{Action: busker.Create, Desired: bus}, {Action: busker.Create, Desired: sub}}
	busker.RegisterBus("fake", fake.Bus{Log: &log, Changes: created, Teardown: []busker.Change{{Action: busker.Delete, Live: bus}}})
	busker.RegisterBus("broken", fake.Bus{Log: &log, Changes: created, Fail: sub.Name})
	busker.RegisterBus("idle", fake.Bus{Log: &log})
	busker.RegisterSource("fake", fake.Source{Kind: "fake"})
	busker.RegisterDestination("fake", fake.Destination{Port: "http"})
}

func directory(t *testing.T, driver string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range map[string]string{
		"bus.yml":              "bus: {name: prod, driver: " + driver + "}",
		"sources/billing.yml":  "source: {name: billing, driver: fake, events: [{type: invoice_paid}]}",
		"destinations/crm.yml": "destination: {name: crm, driver: fake}",
		"subscriptions/x.yml":  "subscription: {name: x, source: billing, events: [invoice_paid], destination: crm}",
	} {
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

// run returns what the command printed and its error.
func run(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd := root()
	cmd.SetArgs(args)
	cmd.SetIn(strings.NewReader(stdin))
	cmd.SetOut(&out)
	err := cmd.Execute()
	return out.String(), err
}

func TestCheck(t *testing.T) {
	if out, err := run(t, "", "check", directory(t, "fake")); err != nil || out != "ok: 4 files\n" {
		t.Errorf("got %q, %v", out, err)
	}
	want := `bus.yml: driver "nats" isn't built into this busker. It has: broken, fake, idle, needy`
	if _, err := run(t, "", "check", directory(t, "nats")); err == nil || err.Error() != want {
		t.Errorf("got %v, want %s", err, want)
	}
}

func TestPlan(t *testing.T) {
	log = nil
	out, err := run(t, "", "plan", directory(t, "fake"))
	if err != nil || !strings.HasSuffix(out, "\n2 to create.\n") || len(log) > 0 {
		t.Errorf("got %q, %v, applied %q", out, err, log)
	}
}

func TestApplyAndDestroy(t *testing.T) {
	const applied = "bus: create busker-prod--bus create busker-prod--x--billing"
	const held = "these hold events, so pass --allow-data-loss to remove them: bus busker-prod--bus"
	tests := []struct {
		name, driver, stdin string
		args                []string
		out, err, log       string
	}{
		{"yes", "fake", "y\n", []string{"apply"}, "Applied 2 changes.\n\nThe bus is called prod.\n", "", applied},
		{"no", "fake", "n\n", []string{"apply"}, "Apply these changes? [y/N] ", "nothing applied", ""},
		{"just enter", "fake", "\n", []string{"apply"}, "Apply these changes? [y/N] ", "nothing applied", ""},
		{"no input", "fake", "", []string{"apply"}, "Apply these changes? [y/N] ", "nobody answered, so nothing was applied. Pass --yes to skip the question", ""},
		{"--yes", "fake", "", []string{"apply", "--yes"}, "Applied 2 changes.\n\nThe bus is called prod.\n", "", applied},
		{"nothing to do", "idle", "", []string{"apply"}, "No changes.\n", "", ""},
		{"stopped partway", "broken", "", []string{"apply", "--yes"}, "\nStopped partway. These were applied, and running it again carries on from here:\n+ create   bus  busker-prod--bus\n", "create busker-prod--x--billing: access denied", ""},
		{"destroy refuses before asking", "fake", "y\n", []string{"destroy"}, "\n1 to delete.\n", held, ""},
		{"destroy with the flag", "fake", "y\n", []string{"destroy", "--allow-data-loss"}, "Applied 1 change.\n", "", "bus: delete busker-prod--bus"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log = nil
			out, err := run(t, tt.stdin, append(tt.args, directory(t, tt.driver))...)
			if !strings.HasSuffix(out, tt.out) {
				t.Errorf("printed:\n%s\nwant it to end with:\n%s", out, tt.out)
			}
			if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
				t.Errorf("got error %v, want %q", err, tt.err)
			}
			if got := strings.Join(log, "; "); got != tt.log {
				t.Errorf("applied %q, want %q", got, tt.log)
			}
		})
	}
}

func TestApplyRefusesAPipeWithoutYes(t *testing.T) {
	log = nil
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close() // left open, so a read would hang
	cmd := root()
	cmd.SetArgs([]string{"apply", directory(t, "fake")})
	cmd.SetIn(r)
	cmd.SetOut(&bytes.Buffer{})
	if err := cmd.Execute(); err == nil || len(log) > 0 {
		t.Errorf("got %v, applied %q", err, log)
	}
}

func TestPublish(t *testing.T) {
	dir := directory(t, "fake")
	file := filepath.Join(t.TempDir(), "data.json")
	if err := os.WriteFile(file, []byte(`{"n":2}`), 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name                          string
		source, eventType, data, want string
		err                           string
	}{
		{"published", "billing", "invoice_paid", `{"n":1}`, `publish billing invoice_paid inv-1 {"n":1}`, ""},
		{"from a file", "billing", "invoice_paid", "@" + file, `publish billing invoice_paid inv-1 {"n":2}`, ""},
		{"unknown source", "shop", "invoice_paid", "{}", "", `source "shop" has no file in sources/`},
		{"undeclared type", "billing", "refunded", "{}", "", `source "billing" doesn't declare event "refunded"`},
		{"not JSON", "billing", "invoice_paid", "{", "", "--data isn't valid JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log = nil
			out, err := run(t, "", "publish", dir, "--source", tt.source, "--type", tt.eventType, "--subject", "inv-1", "--data", tt.data)
			if (err == nil) != (tt.err == "") || (err != nil && err.Error() != tt.err) {
				t.Errorf("got error %v, want %q", err, tt.err)
			}
			if got := strings.Join(log, "; "); got != tt.want || (tt.err == "") != strings.HasPrefix(out, "Published event ") {
				t.Errorf("published %q, want %q; printed %q", got, tt.want, out)
			}
		})
	}
}

func TestTopology(t *testing.T) {
	file := filepath.Join(t.TempDir(), "map.html")
	out, err := run(t, "", "topology", directory(t, "fake"), "--out", file)
	if err != nil || out != "Wrote "+file+".\n" {
		t.Errorf("got %q, %v", out, err)
	}
	page, err := os.ReadFile(file)
	if err != nil || !strings.Contains(string(page), `"subscription":"x"`) {
		t.Errorf("the page doesn't show subscription x: %v", err)
	}
	if _, err := run(t, "", "topology", directory(t, "nats"), "--out", filepath.Join(t.TempDir(), "x")); err == nil {
		t.Error("drew a broker that doesn't pass check")
	}
}

func TestSchema(t *testing.T) {
	out, err := run(t, "", "schema", "bus")
	if err != nil || !json.Valid([]byte(out)) || !strings.Contains(out, `"broken"`) {
		t.Errorf("got %v, and the schema doesn't list the drivers built in:\n%s", err, out)
	}
	if _, err := run(t, "", "schema", "topic"); err == nil {
		t.Error("printed a schema for a kind that doesn't exist")
	}
}
