package eventbridge

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
)

type statement struct {
	Sid       string                    `json:"Sid,omitempty"`
	Effect    string                    `json:"Effect"`
	Principal map[string]string         `json:"Principal,omitempty"`
	Action    string                    `json:"Action"`
	Resource  string                    `json:"Resource,omitempty"`
	Condition map[string]map[string]any `json:"Condition,omitempty"`
}

func document(statements ...statement) string {
	raw, err := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": statements})
	if err != nil {
		panic(err) // only strings, so it can't fail
	}
	return string(raw)
}

const sourceKey = "events:Metadata/ce-source"

func onlySources(sources []string) map[string]map[string]any {
	return map[string]map[string]any{"StringEquals": {sourceKey: sources}}
}

// publishDocument lets a role publish as its own sources. Finding the bus needs a list
// permission, because the bus's ARN has a generated ID.
func publishDocument(busPattern string, sources []string) string {
	return document(
		statement{Sid: "Publish", Effect: "Allow", Action: "events:PutRawEvents", Resource: busPattern, Condition: onlySources(sources)},
		statement{Sid: "FindTheBus", Effect: "Allow", Action: "events:ListEventBuses", Resource: "*"},
	)
}

// busDocument lets roles in other accounts publish as their own sources.
func busDocument(busARN string, publishers map[string][]string) string {
	var out []statement
	for _, role := range slices.Sorted(maps.Keys(publishers)) {
		out = append(out, statement{
			Effect: "Allow", Principal: map[string]string{"AWS": role}, Action: "events:PutRawEvents", Resource: busARN, Condition: onlySources(publishers[role]),
		})
	}
	return document(out...)
}

var trustDocument = document(statement{Effect: "Allow", Principal: map[string]string{"Service": "events.amazonaws.com"}, Action: "sts:AssumeRole"})

// deliverDocument lets EventBridge send to one target and one dead-letter queue.
func deliverDocument(port, target, deadLetter string) string {
	action := "sqs:SendMessage"
	if port == "http" {
		action = "events:InvokeApiDestination"
	}
	return document(
		statement{Sid: "Target", Effect: "Allow", Action: action, Resource: target},
		statement{Sid: "DeadLetter", Effect: "Allow", Action: "sqs:SendMessage", Resource: deadLetter},
	)
}

// readDocument returns a policy's statements, or none if it isn't one busker could have written.
func readDocument(doc string) []statement {
	var out struct{ Statement []statement }
	if json.Unmarshal([]byte(doc), &out) != nil {
		return nil
	}
	return out.Statement
}

// sourcesIn reads back the sources a statement allows.
func sourcesIn(s statement) []string {
	switch v := s.Condition["StringEquals"][sourceKey].(type) {
	case string:
		return []string{v}
	case []any:
		var out []string
		for _, item := range v {
			if text, ok := item.(string); ok {
				out = append(out, text)
			}
		}
		return out
	}
	return nil
}

// sameJSON compares two documents. AWS may return a one-item list as a bare value.
func sameJSON(a, b string) bool {
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return a == b
	}
	return reflect.DeepEqual(unwrap(x), unwrap(y))
}

func unwrap(v any) any {
	switch v := v.(type) {
	case []any:
		if len(v) == 1 {
			return unwrap(v[0])
		}
		out := make([]any, len(v))
		for i := range v {
			out[i] = unwrap(v[i])
		}
		return out
	case map[string]any:
		out := map[string]any{}
		for k := range v {
			out[k] = unwrap(v[k])
		}
		return out
	}
	return v
}

// drift lists the names whose check failed.
func drift(checks map[string]bool) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(checks)) {
		if !checks[name] {
			out = append(out, name)
		}
	}
	return strings.Join(out, ", ")
}
