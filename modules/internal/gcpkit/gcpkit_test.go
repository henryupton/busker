package gcpkit

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/henryupton/busker/reconcile"
)

func TestValidate(t *testing.T) {
	for _, tt := range []struct{ project, region, err string }{
		{"my-project", "australia-southeast1", ""},
		{"", "us-central1", "project is required"},
		{"123456789012", "us-central1", "isn't a project ID"},
		{"my-project", "", "region is required"},
		{"my-project", "us-central1-a", "isn't a Google Cloud region"},
	} {
		err := ValidatePlace(tt.project, tt.region)
		if (err == nil) != (tt.err == "") || err != nil && !strings.Contains(err.Error(), tt.err) {
			t.Errorf("%s in %s: got %v", tt.project, tt.region, err)
		}
	}
	for label, ok := range map[[2]string]bool{
		{"goog-managed-by", "x"}: false,
		{"team", "crm"}:          true, {"team", ""}: true, {"équipe", "crm"}: true,
		{"Team", "crm"}: false, {"team", "Payments"}: false, {"team", "a b"}: false, {"1st", "x"}: false, {"team", strings.Repeat("x", 64)}: false, {OwnerLabel, "x"}: false,
	} {
		if err := CheckLabels(map[string]string{label[0]: label[1]}); (err == nil) != ok {
			t.Errorf("%v: got %v", label, err)
		}
	}
}

func TestLabels(t *testing.T) {
	s := Scope{Deployment: "prod"}
	got, err := s.Unlabel("topic", "x", map[string]string{OwnerLabel: "prod", "team": "crm", "goog-managed-by": "x"})
	if err != nil || !reflect.DeepEqual(got, map[string]string{"team": "crm"}) {
		t.Errorf("got %v, %v", got, err)
	}
	if _, err := s.Unlabel("topic", "x", map[string]string{OwnerLabel: "prod-eu"}); !errors.Is(err, reconcile.ErrNotOurs{Kind: "topic", Name: "x"}) {
		t.Errorf("got %v", err)
	}
}

func TestPolicy(t *testing.T) {
	const role, me = "roles/x", "serviceAccount:me@p.iam.gserviceaccount.com"
	conditional := Binding{Role: role, Members: []string{me}, Condition: json.RawMessage(`{"expression":"false"}`)}
	p := Policy{Version: 3, Etag: "e", Bindings: []Binding{{Role: role, Members: []string{"user:a", me}}, {Role: "roles/y", Members: []string{me}}, conditional}}
	if !p.Has(role, me) || p.Has("roles/z", me) {
		t.Error("Has is wrong")
	}
	without := p.With(role, me, false)
	want := Policy{Version: 3, Etag: "e", Bindings: []Binding{{Role: role, Members: []string{"user:a"}}, {Role: "roles/y", Members: []string{me}}, conditional}}
	if !reflect.DeepEqual(without, want) || without.Has(role, me) {
		t.Errorf("got %+v", without)
	}
	if again := without.With(role, me, true); !again.Has(role, me) || len(p.Bindings[0].Members) != 2 {
		t.Errorf("got %+v, and the first is now %+v", again, p)
	}
	for _, email := range []string{"", "me@p.iam.gserviceaccount.com"} {
		if got, ok := Grant(role, email).Grantee(role); !ok || got != email {
			t.Errorf("%q: got %q, %v", email, got, ok)
		}
	}
	for _, p := range []Policy{p, {Bindings: []Binding{conditional}}, {Bindings: []Binding{{Role: role, Members: []string{"allUsers"}}}}, Grant("roles/y", "me")} {
		if got, ok := p.Grantee(role); ok {
			t.Errorf("%+v: got %q", p, got)
		}
	}
}

func TestPatient(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if calls++; calls < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if string(body) != `{"policy":{"etag":"e"}}` {
			w.WriteHeader(http.StatusBadRequest)
		}
		w.Write([]byte("{}"))
	}))
	defer server.Close()
	client := &http.Client{Transport: Patient(http.DefaultTransport)}
	if err := SetPolicy(context.Background(), client, server.URL+"/v1/x", Policy{Etag: "e"}); err != nil || calls != 3 {
		t.Errorf("got %v after %d calls", err, calls)
	}
	server.Config.Handler = http.NotFoundHandler()
	if _, err := GetPolicy(context.Background(), client, server.URL+"/v1/x"); err == nil || Gone(err) != nil {
		t.Errorf("got %v", err)
	}
}
