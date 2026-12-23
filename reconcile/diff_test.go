package reconcile

import (
	"strings"
	"testing"

	"github.com/henryupton/busker"
)

func res(kind, name string, spec map[string]any) busker.Resource {
	return busker.Resource{Kind: kind, Name: name, Spec: spec, Fixed: []string{"type"}}
}

func summary(p busker.Plan) string {
	var out []string
	for _, c := range p.Changes {
		line := string(c.Action) + " " + c.Resource().Name
		if len(c.Fields) > 0 {
			line += " (" + strings.Join(c.Fields, ",") + ")"
		}
		out = append(out, line)
	}
	return strings.Join(out, "; ")
}

func TestDiff(t *testing.T) {
	bus := res("bus", "b", map[string]any{"days": 7})
	sub := res("subscriber", "s", map[string]any{"type": "FIFO", "attempts": 5})
	tests := []struct {
		name          string
		desired, live []busker.Resource
		want          string
	}{
		{"nothing to do", []busker.Resource{bus}, []busker.Resource{bus}, ""},
		{"create in order", []busker.Resource{bus, sub}, nil, "create b; create s"},
		{"delete in reverse", nil, []busker.Resource{bus, sub}, "delete s; delete b"},
		{"update", []busker.Resource{sub}, []busker.Resource{res("subscriber", "s", map[string]any{"type": "FIFO", "attempts": 3})}, "update s (attempts)"},
		{"replace a fixed field", []busker.Resource{sub}, []busker.Resource{res("subscriber", "s", map[string]any{"type": "UNORDERED", "attempts": 5})}, "replace s (type)"},
		{"ignore cloud defaults and number types", []busker.Resource{bus}, []busker.Resource{res("bus", "b", map[string]any{"days": 7.0, "arn": "x"})}, ""},
		{"empty equals missing", []busker.Resource{res("bus", "b", map[string]any{"labels": map[string]string(nil), "types": []string{}})}, []busker.Resource{res("bus", "b", map[string]any{"labels": map[string]string{}})}, ""},
		{"cleared list", []busker.Resource{res("bus", "b", map[string]any{"types": []string(nil)})}, []busker.Resource{res("bus", "b", map[string]any{"types": []string{"a"}})}, "update b (types)"},
		{"zero isn't missing", []busker.Resource{res("bus", "b", map[string]any{"days": 0})}, []busker.Resource{res("bus", "b", nil)}, "update b (days)"},
		{"same name, different kind", []busker.Resource{bus}, []busker.Resource{res("queue", "b", nil)}, "create b; delete b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := summary(Diff(tt.desired, tt.live)); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
