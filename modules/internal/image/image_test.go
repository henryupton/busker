package image

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// registry is enough of one to push to and pull from. It refuses anything that doesn't match
// its digest, and a manifest that names something it doesn't have.
type registry struct {
	blobs, manifests map[string][]byte
	uploads          []int // sizes
}

func (r *registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	kind, name, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/v2/p/r/worker/"), "/")
	put := func(into map[string][]byte, sum string) {
		if digest(body) != sum {
			http.Error(w, "DIGEST_INVALID", http.StatusBadRequest)
			return
		}
		into[sum] = body
		w.WriteHeader(http.StatusCreated)
	}
	get := func(from map[string][]byte) {
		found, ok := from[name]
		if !ok {
			http.NotFound(w, req)
			return
		}
		w.Write(found)
	}
	switch {
	case req.Method == http.MethodPost:
		w.Header().Set("Location", "/v2/p/r/worker/upload/1?state=abc")
		w.WriteHeader(http.StatusAccepted)
	case kind == "upload" && req.URL.Query().Get("state") == "abc":
		r.uploads = append(r.uploads, len(body))
		put(r.blobs, req.URL.Query().Get("digest"))
	case kind == "manifests" && req.Method == http.MethodPut:
		var m manifest
		_ = json.Unmarshal(body, &m)
		for _, b := range append(m.Layers, m.Config) {
			if got, ok := r.blobs[b.Digest]; !ok || len(got) != b.Size {
				http.Error(w, "MANIFEST_BLOB_UNKNOWN", http.StatusBadRequest)
				return
			}
		}
		put(r.manifests, name)
	case kind == "manifests":
		get(r.manifests)
	default:
		get(r.blobs)
	}
}

func TestPushAndReadBack(t *testing.T) {
	fake := &registry{blobs: map[string][]byte{}, manifests: map[string][]byte{}}
	server := httptest.NewServer(fake)
	defer server.Close()
	r := Registry{Client: server.Client(), URL: server.URL + "/v2/p/r/worker"}
	ctx := context.Background()
	busker := bytes.Repeat([]byte("busker"), 1000)

	first, err := Build("amd64", busker, []byte(`{"n":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if again, err := Build("amd64", busker, []byte(`{"n":1}`)); err != nil || again.Digest() != first.Digest() {
		t.Errorf("the same input gave %s and %s, %v", first.Digest(), again.Digest(), err)
	}
	if _, err := r.Settings(ctx, first.Digest()); !errors.Is(err, ErrMissing) {
		t.Errorf("got %v before it was pushed", err)
	}
	if err := r.Push(ctx, first); err != nil {
		t.Fatal(err)
	}
	if got, err := r.Settings(ctx, first.Digest()); err != nil || string(got) != `{"n":1}` {
		t.Errorf("got %s, %v", got, err)
	}

	// Only the config and the settings are new.
	second, err := Build("amd64", busker, []byte(`{"n":2}`))
	if err != nil {
		t.Fatal(err)
	}
	fake.uploads = nil
	if err := r.Push(ctx, second); err != nil {
		t.Fatal(err)
	}
	if len(fake.uploads) != 2 || slices.Contains(fake.uploads, len(second.blobs[1].body)) {
		t.Errorf("uploaded %v bytes", fake.uploads)
	}
}

func TestRefusals(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no access", http.StatusForbidden) }))
	defer server.Close()
	i, err := Build("amd64", []byte("busker"), nil)
	if err != nil {
		t.Fatal(err)
	}
	err = Registry{Client: server.Client(), URL: server.URL}.Push(context.Background(), i)
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Errorf("got %v", err)
	}
}

func TestSettingsOfSomeoneElsesImage(t *testing.T) {
	fake := &registry{blobs: map[string][]byte{}, manifests: map[string][]byte{"sha256:x": []byte(`{"layers":[{"digest":"sha256:a"}]}`)}}
	server := httptest.NewServer(fake)
	defer server.Close()
	if _, err := (Registry{Client: server.Client(), URL: server.URL + "/v2/p/r/worker"}).Settings(context.Background(), "sha256:x"); !errors.Is(err, ErrMissing) {
		t.Errorf("got %v", err)
	}
}
