package busker

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNewEvent(t *testing.T) {
	a, err := NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"total": 5})
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewEvent("billing", "invoice_paid", "inv-1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == "" || a.ID == b.ID {
		t.Errorf("IDs should be unique: %q and %q", a.ID, b.ID)
	}
	if string(a.Data) != `{"total":5}` || string(b.Data) != "null" || a.SpecVersion != "1.0" || time.Since(a.Time) > time.Minute {
		t.Errorf("got %+v and %+v", a, b)
	}
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"specversion":"1.0"`, `"subject":"inv-1"`, `"data":{"total":5}`, `"datacontenttype":"application/json"`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("missing %s in %s", want, raw)
		}
	}
	if _, err := NewEvent("billing", "invoice_paid", "", nil); err == nil || err.Error() != "event: subject is required" {
		t.Errorf("got %v", err)
	}
	if _, err := NewEvent("billing", "invoice_paid", "x", make(chan int)); err == nil {
		t.Error("data that isn't JSON should fail")
	}
}

func TestEventValidate(t *testing.T) {
	good, err := NewEvent("billing", "invoice_paid", "inv-1", 1)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		want   string
		change func(e *Event)
	}{
		{"", func(*Event) {}},
		{"event: specversion must be 1.0", func(e *Event) { e.SpecVersion = "0.3" }},
		{"event: id is required", func(e *Event) { e.ID = "" }},
		{"event: source is required", func(e *Event) { e.Source = "" }},
		{"event: type is required", func(e *Event) { e.Type = "" }},
		{"event: subject is required", func(e *Event) { e.Subject = "" }},
		{"event: time is required", func(e *Event) { e.Time = time.Time{} }},
		{"event: data is required", func(e *Event) { e.Data = nil }},
		{"event: data isn't valid JSON", func(e *Event) { e.Data = json.RawMessage("{") }},
	}
	for _, tt := range tests {
		e := good
		tt.change(&e)
		err := e.Validate()
		if (err == nil) != (tt.want == "") || (err != nil && err.Error() != tt.want) {
			t.Errorf("got %v, want %q", err, tt.want)
		}
	}
}
