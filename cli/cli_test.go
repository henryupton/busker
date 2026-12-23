package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/fake"
)

func init() {
	busker.RegisterBus("fake", fake.Bus{})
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
	want := `bus.yml: driver "nats" isn't built into this busker. It has: fake`
	if _, err := run(t, "", "check", directory(t, "nats")); err == nil || err.Error() != want {
		t.Errorf("got %v, want %s", err, want)
	}
}
