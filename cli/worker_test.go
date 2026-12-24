package cli

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/fake"
)

func TestRelease(t *testing.T) {
	for version, want := range map[string]string{
		"v0.3.0": "0.3.0", "v1.0.0-rc.1": "1.0.0-rc.1", "(devel)": "", "": "", "v0.3.0+dirty": "",
		"v0.3.1-0.20261224093000-0123456789ab": "", "v0.0.0-20261224093000-0123456789ab": "",
	} {
		if got := release(version); got != want {
			t.Errorf("%s: got %q, want %q", version, got, want)
		}
	}
}

// needy is a bus that delivers with a worker. It records which build it was given.
type needy struct{ fake.Bus }

var given []busker.Worker

func (n needy) Plan(ctx context.Context, b busker.Broker) (busker.Plan, error) {
	given = append(given, b.Worker)
	return n.Bus.Plan(ctx, b)
}

func (n needy) Apply(ctx context.Context, b busker.Broker, p busker.Plan) error {
	given = append(given, b.Worker)
	return n.Bus.Apply(ctx, b, p)
}

func (needy) Consume(ctx context.Context, b busker.Broker, deliver busker.DeliverFunc) error {
	return deliver(ctx, b.Routes[0].Name, []byte(`{"id":"e1","source":"billing"}`))
}

type sender struct{}

func (sender) Send(_ context.Context, _ busker.Endpoint, _ string, m busker.Message) error {
	log = append(log, "sent "+m.ID+" "+string(m.Body))
	return nil
}

func init() {
	sub := &busker.Resource{Kind: "function", Name: "busker-prod--worker"}
	busker.RegisterBus("needy", needy{fake.Bus{Log: &log, Changes: []busker.Change{{Action: busker.Create, Desired: sub}}, Teardown: []busker.Change{{Action: busker.Delete, Live: sub}}}})
	busker.RegisterSender("http", sender{})
}

func TestApplyFindsTheWorker(t *testing.T) {
	dir := directory(t, "needy")
	linux := filepath.Join(t.TempDir(), "busker-linux")
	src := filepath.Join(t.TempDir(), "main.go")
	if err := os.WriteFile(src, []byte("package main\n\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	build := exec.Command("go", "build", "-o", linux, src)
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	given, log = nil, nil
	if out, err := run(t, "", "apply", dir, "--yes", "--worker-binary", linux); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if len(given) != 2 || given[0].Version == "" || given[0] != given[1] || given[1].Path != linux {
		t.Errorf("gave %+v", given)
	}
	if _, err := run(t, "", "plan", dir, "--worker-binary", src); err == nil || !strings.Contains(err.Error(), "isn't a Linux binary") {
		t.Errorf("got %v", err)
	}
	given = nil
	if out, err := run(t, "", "destroy", dir, "--yes"); err != nil || given[0] != (busker.Worker{}) {
		t.Errorf("destroy needs no worker, but got %v, %+v: %s", err, given, out)
	}
}

func TestWorker(t *testing.T) {
	file := filepath.Join(t.TempDir(), "settings.json")
	write := func(driver string) {
		raw := `{"bus":{"name":"prod","driver":"` + driver + `"},"routes":[{"name":"x","attempts":1,"payload":{"n":9007199254740993},"destination":{"endpoint":{"port":"http"}}}]}`
		if err := os.WriteFile(file, []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	log = nil
	write("needy")
	if out, err := run(t, "", "worker", file); err != nil || len(log) != 1 || log[0] != `sent billing/e1 {"n":9007199254740993}` {
		t.Errorf("got %q, %v, %s", log, err, out)
	}
	write("fake")
	if _, err := run(t, "", "worker", file); err == nil || err.Error() != `bus driver "fake" doesn't use a worker` {
		t.Errorf("got %v", err)
	}
	if out, _ := run(t, "", "--help"); strings.Contains(out, "worker") {
		t.Errorf("help should leave the worker out:\n%s", out)
	}
}
