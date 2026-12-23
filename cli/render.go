package cli

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/henryupton/busker"
)

var symbols = map[busker.Action]string{busker.Create: "+", busker.Update: "~", busker.Replace: "!", busker.Delete: "-"}

// render describes a plan, with a count of each action at the end.
func render(changes []busker.Change) string {
	if len(changes) == 0 {
		return "No changes.\n"
	}
	counts := map[busker.Action]int{}
	for _, c := range changes {
		counts[c.Action]++
	}
	var totals []string
	for _, a := range []busker.Action{busker.Create, busker.Update, busker.Replace, busker.Delete} {
		if counts[a] > 0 {
			totals = append(totals, fmt.Sprintf("%d to %s", counts[a], a))
		}
	}
	return lines(changes) + "\n" + strings.Join(totals, ", ") + ".\n"
}

// lines has one line per change. A single changed field goes on the same line, and
// several go underneath.
func lines(changes []busker.Change) string {
	kind, name := 0, 0
	for _, c := range changes {
		kind, name = max(kind, len(c.Resource().Kind)), max(name, len(c.Resource().Name))
	}
	var out strings.Builder
	for _, c := range changes {
		r := c.Resource()
		var beside, below []string
		for _, f := range c.Fields {
			below = append(below, differences(f, c.Live.Spec[f], c.Desired.Spec[f])...)
		}
		if len(below) == 1 {
			beside, below = below, nil
		}
		if c.Live != nil && c.Live.HoldsData && (c.Action == busker.Delete || c.Action == busker.Replace) {
			beside = append(beside, "holds events")
		}
		line := fmt.Sprintf("%s %-7s  %-*s  %-*s  %s", symbols[c.Action], c.Action, kind, r.Kind, name, r.Name, strings.Join(beside, ", "))
		out.WriteString(strings.TrimRight(line, " ") + "\n")
		for _, b := range below {
			out.WriteString("             " + b + "\n")
		}
	}
	return out.String()
}

// differences looks inside maps, so that one changed entry doesn't show the whole of both.
func differences(name string, live, desired any) []string {
	was, wasMap := live.(map[string]any)
	want, wantMap := desired.(map[string]any)
	if !wasMap || !wantMap {
		if show(live) == show(desired) {
			return nil
		}
		return []string{fmt.Sprintf("%s: %s -> %s", name, show(live), show(desired))}
	}
	keys := maps.Clone(was)
	maps.Copy(keys, want)
	var out []string
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		out = append(out, differences(name+"."+k, was[k], want[k])...)
	}
	return out
}

func show(v any) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	switch s := string(raw); s {
	case `""`, "null", "[]", "{}":
		return "none"
	default:
		return s
	}
}
