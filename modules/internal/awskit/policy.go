package awskit

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/iam/types"
)

type Statement struct {
	Sid       string                    `json:"Sid,omitempty"`
	Effect    string                    `json:"Effect"`
	Principal map[string]string         `json:"Principal,omitempty"`
	Action    any                       `json:"Action"` // a string, or a list of them
	Resource  any                       `json:"Resource,omitempty"`
	Condition map[string]map[string]any `json:"Condition,omitempty"`
}

func Document(statements ...Statement) string {
	raw, err := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": statements})
	if err != nil {
		panic(err) // only strings, so it can't fail
	}
	return string(raw)
}

// ReadDocument returns a policy's statements, or none if it isn't one busker could have written.
func ReadDocument(doc string) []Statement {
	var out struct{ Statement []Statement }
	if json.Unmarshal([]byte(doc), &out) != nil {
		return nil
	}
	return out.Statement
}

// SameJSON compares two documents. AWS may return a one-item list as a bare value.
func SameJSON(a, b string) bool {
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

// Drift lists the names whose check failed.
func Drift(checks map[string]bool) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(checks)) {
		if !checks[name] {
			out = append(out, name)
		}
	}
	return strings.Join(out, ", ")
}

func IAMTags(tags []types.Tag) map[string]string {
	out := map[string]string{}
	for _, t := range tags {
		out[*t.Key] = *t.Value
	}
	return out
}

func ToIAMTags(tags map[string]string) []types.Tag {
	var out []types.Tag
	for k, v := range tags {
		out = append(out, types.Tag{Key: &k, Value: &v})
	}
	return out
}
