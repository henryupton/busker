package config

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/henryupton/busker/internal/schema"
)

// The schema and the loader describe the same files separately, so check they agree.
func TestSchemaMatchesTheLoader(t *testing.T) {
	for kind, doc := range map[string]any{"bus": busDoc{}, "source": sourceDoc{}, "destination": destinationDoc{}, "subscription": subscriptionDoc{}} {
		s, err := schema.For(kind)
		if err != nil {
			t.Fatal(err)
		}
		fields := dig(s, "properties", kind, "properties").(map[string]any)
		if got, want := slices.Sorted(maps.Keys(fields)), keys(reflect.TypeOf(doc).Field(0).Type); !slices.Equal(got, want) {
			t.Errorf("%s: the schema has %q and the loader reads %q", kind, got, want)
		}
		if got := dig(fields, "name", "pattern"); got != namePattern.String() {
			t.Errorf("%s: the schema's name pattern is %v", kind, got)
		}
	}

	bus, _ := schema.For("bus")
	fields := dig(bus, "properties", "bus", "properties").(map[string]any)
	if dig(fields, "name", "maxLength") != maxBusName || dig(fields, "retention", "default") != defaultRetention || dig(fields, "retention", "pattern") == "" {
		t.Errorf("the bus's limits differ: %v", fields)
	}
	source, _ := schema.For("source")
	event := dig(source, "properties", "source", "properties", "events", "items", "properties").(map[string]any)
	if got, want := slices.Sorted(maps.Keys(event)), keys(reflect.TypeFor[EventType]()); !slices.Equal(got, want) {
		t.Errorf("an event has %q in the schema and the loader reads %q", got, want)
	}
	sub, _ := schema.For("subscription")
	fields = dig(sub, "properties", "subscription", "properties").(map[string]any)
	if dig(fields, "attempts", "default") != defaultAttempts || dig(fields, "payload", "additionalProperties", "then", "pattern") != pathPattern.String() {
		t.Errorf("the subscription's limits differ: %v", fields)
	}
}

func dig(m any, path ...string) any {
	for _, key := range path {
		m = m.(map[string]any)[key]
	}
	return m
}

// keys lists the YAML keys of a struct, including those of an inlined one.
func keys(t reflect.Type) []string {
	var out []string
	for i := range t.NumField() {
		f := t.Field(i)
		if name, _, _ := strings.Cut(f.Tag.Get("yaml"), ","); name != "" {
			out = append(out, name)
		} else {
			out = append(out, keys(f.Type)...)
		}
	}
	slices.Sort(out)
	return out
}
