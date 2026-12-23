package worker

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/henryupton/busker"
)

func TestSettingsReadBack(t *testing.T) {
	crm := busker.Destination{Name: "crm", Driver: "http", Enabled: true, Labels: map[string]string{"team": "crm"}, Endpoint: busker.Endpoint{Port: "http", Address: "https://crm.example.com"}}
	b := busker.Broker{
		Bus:     busker.Bus{Name: "prod", Driver: "kinesis", RetentionDays: 7, With: json.RawMessage(`{"region":"ap-southeast-2"}`)},
		Sources: []busker.Source{{Name: "billing"}},
		Routes: []busker.Route{
			{Name: "on", Enabled: true, Sources: []string{"billing"}, Types: []string{"paid"}, Destination: crm, Attempts: 5, Payload: map[string]any{"big": int64(9007199254740993)}, Labels: map[string]string{"a": "b"}},
			{Name: "off", Destination: crm},
		},
	}
	raw, err := json.Marshal(Settings(b))
	if err != nil {
		t.Fatal(err)
	}
	got, err := Read(raw)
	if err != nil {
		t.Fatal(err)
	}
	crm.Labels = nil
	want := busker.Broker{
		Bus:    busker.Bus{Name: "prod", Driver: "kinesis", With: b.Bus.With},
		Routes: []busker.Route{{Name: "on", Enabled: true, Sources: []string{"billing"}, Destination: crm, Attempts: 5, Payload: map[string]any{"big": json.Number("9007199254740993")}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v\nwant %+v", got, want)
	}
}

// build makes a small program, so that Check has real binaries to look at.
func build(t *testing.T, goos, goarch string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out")
	cmd := exec.Command("go", "build", "-o", out, filepath.Join(dir, "main.go"))
	cmd.Env = append(os.Environ(), "GOOS="+goos, "GOARCH="+goarch, "CGO_ENABLED=0")
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, msg)
	}
	return out
}

func TestFind(t *testing.T) {
	linux, mac := build(t, "linux", "arm64"), build(t, "darwin", "arm64")
	if arch, err := Check(linux); arch != "arm64" || err != nil {
		t.Errorf("got %s, %v", arch, err)
	}
	version, err := hash(linux)
	if err != nil || !strings.HasPrefix(version, "build-") {
		t.Fatalf("got %s, %v", version, err)
	}
	tests := []struct {
		name string
		f    Finder
		want busker.Worker
		err  string
	}{
		{"given", Finder{File: linux, Release: "0.3.0"}, busker.Worker{Version: version, Path: linux}, ""},
		{"given the wrong thing", Finder{File: mac}, busker.Worker{}, "isn't a Linux binary"},
		{"given nothing", Finder{File: "nowhere"}, busker.Worker{}, "no such file"},
		{"a release on Linux", Finder{os: "linux", self: linux, Release: "0.3.0"}, busker.Worker{Version: "0.3.0", Path: linux}, ""},
		{"any other build on Linux", Finder{os: "linux", self: linux}, busker.Worker{Version: version, Path: linux}, ""},
		{"a release on a Mac", Finder{os: "darwin", Release: "0.3.0"}, busker.Worker{Version: "0.3.0"}, ""},
		{"any other build on a Mac", Finder{os: "darwin", Package: "example.com/mybusker"}, busker.Worker{}, "GOARCH=amd64 go build -o busker-linux example.com/mybusker"},
	}
	for _, tt := range tests {
		got, err := tt.f.Find()
		if (err == nil) != (tt.err == "") || err != nil && !strings.Contains(err.Error(), tt.err) || got != tt.want {
			t.Errorf("%s: got %+v, %v", tt.name, got, err)
		}
	}
}

func TestFetch(t *testing.T) {
	var packed bytes.Buffer
	z := gzip.NewWriter(&packed)
	w := tar.NewWriter(z)
	for name, body := range map[string]string{"LICENSE": "MIT", "busker": "the binary"} {
		if err := w.WriteHeader(&tar.Header{Name: name, Size: int64(len(body)), Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(packed.Bytes())
	right := hex.EncodeToString(sum[:]) + "  busker_0.3.0_linux_amd64.tar.gz\n"

	for name, tt := range map[string]struct{ sums, err string }{
		"good":          {"abc  other.tar.gz\n" + right, ""},
		"tampered with": {strings.Repeat("0", 64) + "  busker_0.3.0_linux_amd64.tar.gz\n", "doesn't match its checksum"},
		"not listed":    {"", "doesn't match its checksum"},
	} {
		requests := 0
		mux := http.NewServeMux()
		mux.HandleFunc("/v0.3.0/checksums.txt", func(w http.ResponseWriter, _ *http.Request) { requests++; w.Write([]byte(tt.sums)) })
		mux.HandleFunc("/v0.3.0/busker_0.3.0_linux_amd64.tar.gz", func(w http.ResponseWriter, _ *http.Request) { requests++; w.Write(packed.Bytes()) })
		server := httptest.NewServer(mux)
		f := Finder{releases: server.URL, cache: t.TempDir()}
		for range 2 { // the second should come from the cache
			got, err := f.Fetch(context.Background(), busker.Worker{Version: "0.3.0"})
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Errorf("%s: got %v", name, err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if body, err := os.ReadFile(got.Path); err != nil || string(body) != "the binary" {
				t.Errorf("%s: got %s, %v", name, body, err)
			}
			if requests != 2 {
				t.Errorf("%s: made %d requests", name, requests)
			}
		}
		if _, err := f.Fetch(context.Background(), busker.Worker{Version: "9.9.9"}); err == nil || !strings.Contains(err.Error(), "404") {
			t.Errorf("a release that doesn't exist: got %v", err)
		}
		server.Close()
	}
}
