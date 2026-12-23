package http

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/henryupton/busker"
)

func TestSend(t *testing.T) {
	var followed bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST /ok", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if string(body) != `{"id":"e1"}` || r.Header.Get("Api-Key") != "hunter2" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("got %s with %v", body, r.Header)
		}
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("/moved", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/elsewhere", func(http.ResponseWriter, *http.Request) { followed = true })
	mux.HandleFunc("/bad", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		io.WriteString(w, "no email"+strings.Repeat("x", 500))
	})
	mux.HandleFunc("/closed", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	mux.HandleFunc("/slow", func(_ http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body) // or the server doesn't notice the client hang up
		<-r.Context().Done()
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	send := func(path, header string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		return sender{client}.Send(ctx, busker.Endpoint{Address: server.URL + path, AuthHeader: header}, "hunter2", busker.Message{Body: []byte(`{"id":"e1"}`)})
	}
	if err := send("/ok", "Api-Key"); err != nil {
		t.Error(err)
	}
	for path, want := range map[string]string{
		"/moved": "the destination answered 307 Temporary Redirect: ",
		"/bad":   "the destination answered 422 Unprocessable Entity: no email" + strings.Repeat("x", 192),
		"/slow":  "the destination took too long to answer",
	} {
		if err := send(path, "Api-Key"); err == nil || err.Error() != want || errors.Is(err, busker.ErrRefusedSecret) {
			t.Errorf("%s: got %v, want %s", path, err, want)
		}
	}
	if followed {
		t.Error("followed a redirect, which sends the secret somewhere else")
	}
	if err := send("/closed", "Api-Key"); !errors.Is(err, busker.ErrRefusedSecret) {
		t.Errorf("got %v", err)
	}
	if err := send("/closed", ""); err == nil || errors.Is(err, busker.ErrRefusedSecret) {
		t.Errorf("there was no secret to refuse, but got %v", err)
	}
	server.Close()
	if err := send("/ok?key=hidden", ""); err == nil || strings.Contains(err.Error(), "hidden") {
		t.Errorf("got %v", err)
	}
}
