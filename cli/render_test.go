package cli

import (
	"testing"

	"github.com/henryupton/busker"
)

func TestRender(t *testing.T) {
	thing := func(kind, name string, spec map[string]any) *busker.Resource {
		return &busker.Resource{Kind: kind, Name: name, Spec: spec}
	}
	old := thing("queue", "busker-prod--old--dead", nil)
	old.HoldsData = true
	changes := []busker.Change{
		{Action: busker.Create, Desired: thing("subscriber", "busker-prod--crm-invoice-paid--billing", nil)},
		{Action: busker.Update, Fields: []string{"attempts"},
			Desired: thing("subscriber", "busker-prod--ledger-all--billing", map[string]any{"attempts": 5}),
			Live:    thing("subscriber", "busker-prod--ledger-all--billing", map[string]any{"attempts": 3})},
		{Action: busker.Update, Fields: []string{"transform", "types"},
			Desired: thing("subscriber", "busker-prod--x--billing", map[string]any{"transform": "{% a %}", "types": []string{"paid"}}),
			Live:    thing("subscriber", "busker-prod--x--billing", map[string]any{"transform": ""})},
		{Action: busker.Update, Fields: []string{"routes"},
			Desired: thing("function", "busker-prod--worker", map[string]any{"routes": map[string]any{"crm": map[string]any{"attempts": 5.0, "to": "x"}, "new": map[string]any{"to": "y"}}}),
			Live:    thing("function", "busker-prod--worker", map[string]any{"routes": map[string]any{"crm": map[string]any{"attempts": 3.0, "to": "x"}, "old": map[string]any{"to": "z"}}})},
		{Action: busker.Replace, Fields: []string{"target"},
			Desired: thing("subscriber", "busker-prod--ledger-all--orders", map[string]any{"target": "b"}),
			Live:    thing("subscriber", "busker-prod--ledger-all--orders", map[string]any{"target": "a"})},
		{Action: busker.Delete, Live: old},
	}
	want := `+ create   subscriber  busker-prod--crm-invoice-paid--billing
~ update   subscriber  busker-prod--ledger-all--billing        attempts: 3 -> 5
~ update   subscriber  busker-prod--x--billing
             transform: none -> {% a %}
             types: none -> ["paid"]
~ update   function    busker-prod--worker
             routes.crm.attempts: 3 -> 5
             routes.new: none -> {"to":"y"}
             routes.old: {"to":"z"} -> none
! replace  subscriber  busker-prod--ledger-all--orders         target: a -> b
- delete   queue       busker-prod--old--dead                  holds events

1 to create, 3 to update, 1 to replace, 1 to delete.
`
	if got := render(changes); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if got := render(nil); got != "No changes.\n" {
		t.Errorf("got %q", got)
	}
}
