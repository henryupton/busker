package awskit

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/henryupton/busker/reconcile"
)

func TestSameJSON(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{`{"a": ["x"], "b": 1}`, `{"b":1,"a":"x"}`, true},
		{`{"a": ["x", "y"]}`, `{"a":["y","x"]}`, false},
		{`{"a": "x"}`, `{"a":"y"}`, false},
		{``, ``, true},
		{``, `{}`, false},
	}
	for _, tt := range tests {
		if got := SameJSON(tt.a, tt.b); got != tt.want {
			t.Errorf("%s and %s: got %v", tt.a, tt.b, got)
		}
	}
}

func TestLabels(t *testing.T) {
	s := Scope{Deployment: "prod"}
	got, err := s.Labels("queue", "q", map[string]string{OwnerTag: "prod", "team": "crm", "aws:cloudformation:stack-id": "x"})
	if err != nil || !reflect.DeepEqual(got, map[string]string{"team": "crm"}) {
		t.Errorf("got %v, %v", got, err)
	}
	for _, tags := range []map[string]string{nil, {OwnerTag: "prod-eu"}} {
		if _, err := s.Labels("queue", "q", tags); !errors.Is(err, reconcile.ErrNotOurs{Kind: "queue", Name: "q"}) {
			t.Errorf("%v: got %v", tags, err)
		}
	}
	set, remove := ChangedTags(map[string]string{"a": "1", "b": "2", "c": "3"}, map[string]string{"a": "1", "b": "x", "d": "4"})
	if !reflect.DeepEqual(set, map[string]string{"b": "x", "d": "4"}) || !reflect.DeepEqual(remove, []string{"c"}) {
		t.Errorf("set %v, remove %v", set, remove)
	}
}

func TestRetry(t *testing.T) {
	busy := errors.New("busy")
	calls := 0
	err := Retry(context.Background(), time.Minute, func(err error) bool { return err == busy }, func() error {
		if calls++; calls < 2 {
			return busy
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Errorf("got %v after %d calls", err, calls)
	}
	calls = 0
	if err := Retry(context.Background(), time.Minute, func(error) bool { return false }, func() error { calls++; return busy }); err != busy || calls != 1 {
		t.Errorf("an error that won't pass was tried %d times: %v", calls, err)
	}
	if err := Retry(context.Background(), 0, func(error) bool { return true }, func() error { return busy }); err != busy {
		t.Errorf("got %v past the limit", err)
	}
}

func TestSafeID(t *testing.T) {
	if got := SafeID("billing/inv-1"); got != "billing/inv-1" {
		t.Errorf("got %s", got)
	}
	// SQS allows 128 characters, and no spaces or accents, in a message group.
	for _, id := range []string{"billing/" + strings.Repeat("x", 121), "billing/two words", "billing/café"} {
		if got := SafeID(id); len(got) != 64 || got == SafeID(id+"2") {
			t.Errorf("%s: got %s", id, got)
		}
	}
	if id := "billing/" + strings.Repeat("x", 120); SafeID(id) != id {
		t.Error("128 characters should be left alone")
	}
}
