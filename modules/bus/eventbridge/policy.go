package eventbridge

import (
	"maps"
	"slices"

	"github.com/henryupton/busker/modules/internal/awskit"
)

const sourceKey = "events:Metadata/ce-source"

func onlySources(sources []string) map[string]map[string]any {
	return map[string]map[string]any{"StringEquals": {sourceKey: sources}}
}

// publishDocument lets a role publish as its own sources. Finding the bus needs a list
// permission, because the bus's ARN has a generated ID.
func publishDocument(busPattern string, sources []string) string {
	return awskit.Document(
		awskit.Statement{Sid: "Publish", Effect: "Allow", Action: "events:PutRawEvents", Resource: busPattern, Condition: onlySources(sources)},
		awskit.Statement{Sid: "FindTheBus", Effect: "Allow", Action: "events:ListEventBuses", Resource: "*"},
	)
}

// busDocument lets roles in other accounts publish as their own sources.
func busDocument(busARN string, publishers map[string][]string) string {
	var out []awskit.Statement
	for _, role := range slices.Sorted(maps.Keys(publishers)) {
		out = append(out, awskit.Statement{
			Effect: "Allow", Principal: map[string]string{"AWS": role}, Action: "events:PutRawEvents", Resource: busARN, Condition: onlySources(publishers[role]),
		})
	}
	return awskit.Document(out...)
}

var trustDocument = awskit.Document(awskit.Statement{Effect: "Allow", Principal: map[string]string{"Service": "events.amazonaws.com"}, Action: "sts:AssumeRole"})

// deliverDocument lets EventBridge send to one target and one dead-letter queue.
func deliverDocument(port, target, deadLetter string) string {
	action := "sqs:SendMessage"
	if port == "http" {
		action = "events:InvokeApiDestination"
	}
	return awskit.Document(
		awskit.Statement{Sid: "Target", Effect: "Allow", Action: action, Resource: target},
		awskit.Statement{Sid: "DeadLetter", Effect: "Allow", Action: "sqs:SendMessage", Resource: deadLetter},
	)
}

// sourcesIn reads back the sources a statement allows.
func sourcesIn(s awskit.Statement) []string {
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
