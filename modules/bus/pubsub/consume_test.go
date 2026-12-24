package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/googleapi"

	"github.com/henryupton/busker"
)

func made(source, eventType string) string {
	return fmt.Sprintf(`{"id":"e1","source":%q,"type":%q}`, source, eventType)
}

func TestReceive(t *testing.T) {
	const crm, ledger = "busker-prod--crm-invoice-paid--billing--unordered", "busker-prod--ledger-all--orders--ordered"
	paid := made("billing", "invoice_paid")
	gaveUp := &busker.DeliveryError{Attempts: 5, Err: errors.New("it's down")}
	tests := []struct {
		name         string
		subscription string
		event        string
		answer       error // from deliver
		sendErr      error // from the dead-letter queue
		want         int
		sent, dead   []string
	}{
		{"delivers", crm, paid, nil, nil, http.StatusNoContent, []string{"crm-invoice-paid"}, nil},
		{"delivers any type", ledger, made("orders", "whatever"), nil, nil, http.StatusNoContent, []string{"ledger-all"}, nil},
		{"leaves out other types", crm, made("billing", "invoice_sent"), nil, nil, http.StatusNoContent, nil, nil},
		{"drops an impostor", crm, made("orders", "invoice_paid"), nil, nil, http.StatusNoContent, nil, nil},
		{"drops nonsense", crm, "nonsense", nil, nil, http.StatusNoContent, nil, nil},
		{"dead-letters", crm, paid, gaveUp, nil, http.StatusNoContent, []string{"crm-invoice-paid"}, []string{"busker-prod--crm-invoice-paid--dead 5 it's down busker-prod--billing 42 " + paid}},
		{"can't dead-letter", crm, paid, gaveUp, errors.New("denied"), http.StatusServiceUnavailable, []string{"crm-invoice-paid"}, nil},
		{"runs out of time", crm, paid, context.DeadlineExceeded, nil, http.StatusServiceUnavailable, []string{"crm-invoice-paid"}, nil},
		{"an unknown subscription", "busker-prod--new--billing--unordered", paid, nil, nil, http.StatusServiceUnavailable, nil, nil},
		{"the wrong order", "busker-prod--ledger-all--orders--unordered", paid, nil, nil, http.StatusServiceUnavailable, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent, dead []string
			w := newReceiver(settingsFor(example()), func(ctx context.Context, route string, event []byte) error {
				if limit, ok := ctx.Deadline(); !ok || time.Until(limit) > pushTimeout {
					t.Errorf("the time limit is %v", limit)
				}
				if string(event) != tt.event {
					t.Errorf("got %s", event)
				}
				sent = append(sent, route)
				return tt.answer
			}, func(_ context.Context, topic string, body []byte) error {
				var d deadLetter
				if err := json.Unmarshal(body, &d); err != nil {
					return err
				}
				if tt.sendErr == nil {
					dead = append(dead, fmt.Sprintf("%s %d %s %s %s %s", topic, d.Attempts, d.Reason, d.Topic, d.MessageID, d.Event))
				}
				return tt.sendErr
			})
			body, err := json.Marshal(map[string]any{
				"subscription": "projects/my-project/subscriptions/" + tt.subscription,
				"message":      map[string]any{"data": []byte(tt.event), "messageId": "42", "message_id": "42", "publishTime": "2026-12-24T01:30:00Z", "orderingKey": "inv-1"},
			})
			if err != nil {
				t.Fatal(err)
			}
			got := httptest.NewRecorder()
			w.ServeHTTP(got, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(body))))
			if got.Code != tt.want || !reflect.DeepEqual(sent, tt.sent) || !reflect.DeepEqual(dead, tt.dead) {
				t.Errorf("answered %d, want %d\nsent %v, want %v\ndead %v, want %v", got.Code, tt.want, sent, tt.sent, dead, tt.dead)
			}
		})
	}
	got := httptest.NewRecorder()
	newReceiver(example(), nil, nil).ServeHTTP(got, httptest.NewRequest(http.MethodGet, "/", nil))
	if got.Code != http.StatusBadRequest {
		t.Errorf("answered %d to something that isn't from Pub/Sub", got.Code)
	}
}

func TestDeadLetterFitsInPubSub(t *testing.T) {
	m := message{MessageID: "42", Data: []byte(`"` + strings.Repeat("x", maxMessage-10) + `"`)}
	body, err := deadLetterFor(reading{Route: busker.Route{Name: "crm"}}, "busker-prod--billing", m, &busker.DeliveryError{Attempts: 5, Err: errors.New(strings.Repeat("é", 5000))})
	if err != nil || len(body) > maxMessage || !strings.Contains(string(body), `"message_id":"42"`) || !strings.Contains(string(body), "only in the topic") {
		t.Errorf("got %d bytes, %v: %.200s", len(body), err, body)
	}
}

type slowStore struct {
	refusals int
	reads    []string
}

func (s *slowStore) Secret(_ context.Context, name string) (string, error) {
	s.reads = append(s.reads, name)
	if name == "missing" {
		return "", &googleapi.Error{Code: http.StatusNotFound}
	}
	if s.refusals--; s.refusals >= 0 {
		return "", &googleapi.Error{Code: http.StatusForbidden}
	}
	return "x", nil
}

func TestWaitsForAccessToSecrets(t *testing.T) {
	s := &slowStore{refusals: 1}
	waitForAccess(context.Background(), s, []string{"missing", "crm"}, time.Minute)
	if want := []string{"missing", "crm", "crm"}; !reflect.DeepEqual(s.reads, want) {
		t.Errorf("read %v, want %v", s.reads, want)
	}
}

func TestServeStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- serve(ctx, listener, http.NotFoundHandler()) }()
	resp, err := http.Get("http://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("it's still running")
	}
}
