// Package schema describes each kind of broker file as JSON Schema, so that an editor can
// complete and check it. It covers one file at a time; references between files need busker check.
package schema

import (
	"encoding/json"
	"fmt"

	"github.com/invopop/jsonschema"

	"github.com/henryupton/busker"
)

// Kinds are the files that have a schema.
var Kinds = []string{"bus", "source", "destination", "subscription"}

type object = map[string]any

// For returns the schema of one kind of file. The settings under with: come from the modules
// built into this binary.
func For(kind string) (map[string]any, error) {
	buses, sources, destinations := busker.Drivers()
	var body object
	var err error
	switch kind {
	case "bus":
		body = item("Names the deployment, so it's part of each resource's name.", object{
			"retention": text(object{"pattern": "^[1-9][0-9]{0,4}d$", "default": "7d"}, "Whole days the bus keeps events for replay, such as 7d."),
		}, "driver")
		body["properties"].(object)["name"].(object)["maxLength"] = 20
		err = drivers(body, buses, func(driver string) busker.Module { m, _ := busker.LookupBus(driver); return m })
	case "source":
		body = item("Matches the filename. Events carry it as their source.", object{
			"enabled": enabled("false stops the source from publishing, and pauses subscriptions that only use this source."),
			"events": object{
				"type": "array", "minItems": 1, "description": "The event types this source publishes.",
				"items": object{
					"type": "object", "required": []string{"type"}, "additionalProperties": false,
					"properties": object{
						"type":        text(object{"minLength": 1, "not": object{"const": "*"}}, "The event's type, such as invoice_paid."),
						"description": text(nil, "What happened."),
					},
				},
			},
		}, "driver", "events")
		err = drivers(body, sources, func(driver string) busker.Module { m, _ := busker.LookupSource(driver); return m })
	case "destination":
		body = item("Matches the filename.", object{
			"enabled": enabled("false pauses each subscription that delivers here."),
		}, "driver")
		err = drivers(body, destinations, func(driver string) busker.Module { m, _ := busker.LookupDestination(driver); return m })
	case "subscription":
		body = item("Matches the filename.", object{
			"source": text(object{"minLength": 1}, `The source to deliver from, or "*" for each declared source.`),
			"events": object{
				"description": `The event types to deliver, or "*" for all of them.`,
				"oneOf": []any{
					object{"const": "*"},
					object{"type": "array", "minItems": 1, "uniqueItems": true, "items": object{"type": "string", "minLength": 1, "not": object{"const": "*"}}},
				},
			},
			"destination": text(object{"minLength": 1}, "The destination to deliver to."),
			"enabled":     enabled("false pauses the subscription. It starts from new events when it's turned back on."),
			"ordered":     object{"type": "boolean", "default": false, "description": "true delivers events with the same source and subject in the order they were published."},
			"attempts":    object{"type": "integer", "minimum": 1, "maximum": 100, "default": 5, "description": "Deliveries to try before an event is dead-lettered."},
			"payload": object{
				"type":        "object",
				"description": "The delivered body. A value starting $. is a dot path into the event, and anything else is a literal. Leave payload out to deliver the whole event.",
				"additionalProperties": object{
					"type": []string{"string", "number", "boolean"},
					"if":   object{"type": "string", "pattern": `^\$\.`},
					"then": object{"pattern": `^\$(\.[A-Za-z0-9_-]+)+$`},
				},
			},
		}, "source", "events", "destination")
	default:
		return nil, fmt.Errorf("there's no schema for %q", kind)
	}
	return object{
		"$schema": "http://json-schema.org/draft-07/schema#", // the newest draft that common editors all support
		"title":   "busker " + kind, "type": "object", "required": []string{kind}, "additionalProperties": false,
		"properties": object{kind: body},
	}, err
}

// item has the fields that every kind shares, plus its own.
func item(name string, fields object, required ...string) object {
	fields["name"] = text(object{"pattern": "^[a-z0-9]+(-[a-z0-9]+)*$"}, name+" Lowercase letters, digits and single hyphens.")
	fields["description"] = text(nil, "What it is, for people reading the file.")
	fields["labels"] = object{
		"type": "object", "additionalProperties": object{"type": []string{"string", "number", "boolean"}}, "propertyNames": object{"not": object{"pattern": "^busker[:-]"}},
		"description": "Free-form pairs, copied to cloud tags where the service supports them.",
	}
	return object{"type": "object", "additionalProperties": false, "required": append([]string{"name"}, required...), "properties": fields}
}

// drivers adds driver and with to body. Which settings with accepts depends on the driver.
func drivers(body object, names []string, module func(string) busker.Module) error {
	fields := body["properties"].(object)
	fields["driver"] = object{"enum": names, "description": "The module that handles this item."}
	fields["with"] = object{"type": "object", "description": "The driver's own settings."}
	var rules []any
	for _, name := range names {
		with, err := settings(module(name).Describe().Config)
		if err != nil {
			return fmt.Errorf("driver %q: %w", name, err)
		}
		then := object{"properties": object{"with": with}}
		if _, ok := with["required"]; ok {
			then["required"] = []string{"with"}
		}
		rules = append(rules, object{"if": object{"required": []string{"driver"}, "properties": object{"driver": object{"const": name}}}, "then": then})
	}
	if len(rules) > 0 {
		body["allOf"] = rules
	}
	return nil
}

// settings describes a module's config struct. A field is required unless it has omitempty.
func settings(config any) (object, error) {
	if config == nil {
		return object{"type": "object", "maxProperties": 0}, nil
	}
	reflector := jsonschema.Reflector{Anonymous: true, DoNotReference: true}
	raw, err := json.Marshal(reflector.Reflect(config))
	if err != nil {
		return nil, err
	}
	var out object
	err = json.Unmarshal(raw, &out)
	delete(out, "$schema") // only the outer schema says which draft it is
	return out, err
}

func text(rules object, description string) object {
	out := object{"type": "string", "description": description}
	for k, v := range rules {
		out[k] = v
	}
	return out
}

func enabled(description string) object {
	return object{"type": "boolean", "default": true, "description": description}
}
