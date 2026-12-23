package deliver

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// body maps an event to what a destination gets. Without a payload that's the event as it
// was published, down to the byte.
func body(payload map[string]any, event []byte) ([]byte, error) {
	if len(payload) == 0 {
		return event, nil
	}
	d := json.NewDecoder(bytes.NewReader(event))
	d.UseNumber() // so large integers keep their digits
	var root any
	if err := d.Decode(&root); err != nil {
		return nil, fmt.Errorf("the event isn't valid JSON: %w", err)
	}
	fields := map[string]any{}
	for name, v := range payload {
		path, ok := v.(string)
		if !ok || !strings.HasPrefix(path, "$.") {
			fields[name] = v
			continue
		}
		at, found := root, true
		for _, step := range strings.Split(path[2:], ".") {
			if at, found = follow(at, step); !found {
				break
			}
		}
		if found {
			fields[name] = at
		}
	}
	var out bytes.Buffer
	e := json.NewEncoder(&out)
	e.SetEscapeHTML(false)
	err := e.Encode(fields)
	return bytes.TrimSpace(out.Bytes()), err
}

// follow takes one step of a path. A step into a list is a step into each of its items, and
// a single result comes back on its own, because that's what EventBridge does.
func follow(at any, step string) (any, bool) {
	if object, ok := at.(map[string]any); ok {
		v, found := object[step]
		return v, found
	}
	list, _ := at.([]any)
	var found []any
	for _, item := range list {
		if v, ok := follow(item, step); ok {
			found = append(found, v)
		}
	}
	if len(found) == 1 {
		return found[0], true
	}
	var flat []any
	for _, v := range found {
		if inner, ok := v.([]any); ok {
			flat = append(flat, inner...)
		} else {
			flat = append(flat, v)
		}
	}
	if len(flat) == 1 {
		return flat[0], true
	}
	return flat, len(flat) > 0
}
