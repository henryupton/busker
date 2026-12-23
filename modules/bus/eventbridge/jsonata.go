package eventbridge

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// expression turns a payload mapping into an EventBridge JSONata transformer.
// A path that finds nothing leaves its field out.
func expression(payload map[string]any) (string, error) {
	fields := make([]string, 0, len(payload))
	for _, name := range slices.Sorted(maps.Keys(payload)) {
		value, err := operand(payload[name])
		if err != nil {
			return "", fmt.Errorf("payload %q: %w", name, err)
		}
		key, err := literal(name)
		if err != nil {
			return "", err
		}
		fields = append(fields, key+": "+value)
	}
	return "{% {" + strings.Join(fields, ", ") + "} %}", nil
}

func operand(v any) (string, error) {
	s, ok := v.(string)
	if !ok || !strings.HasPrefix(s, "$.") {
		return literal(v)
	}
	// Backticks let a segment contain hyphens.
	return "$events.Data.`" + strings.Join(strings.Split(s[2:], "."), "`.`") + "`", nil
}

// literal encodes a scalar. A percent sign could close the {% %} delimiters early.
func literal(v any) (string, error) {
	raw, err := json.Marshal(v)
	return strings.ReplaceAll(string(raw), "%", `\u0025`), err
}
