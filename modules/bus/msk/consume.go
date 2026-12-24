package msk

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awslambda"
)

// Consume is what the function runs.
func (Bus) Consume(ctx context.Context, b busker.Broker, deliver busker.DeliverFunc) error {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return err
	}
	r, err := newReader(b, deliver, awskit.SendBody(sqs.NewFromConfig(cfg)))
	if err != nil {
		return err
	}
	return awslambda.Serve(ctx, r.batch)
}

type reader struct {
	awslambda.Deliverer
	routes map[string]busker.Route // by alias
}

func newReader(b busker.Broker, deliver busker.DeliverFunc, send func(context.Context, string, string) error) (reader, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return reader{}, fmt.Errorf("with: %w", err)
	}
	scope := awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Bus.Name}
	r := reader{awslambda.Deliverer{Scope: scope, Deliver: deliver, Send: send}, map[string]busker.Route{}}
	for _, route := range b.Routes {
		r.routes[aliasName(b.Bus.Name, route.Name)] = route
	}
	return r, nil
}

// record is one event as Lambda gives it.
type record struct {
	Topic     string
	Partition int
	Offset    int64
	Value     []byte
}

// answer lists the events that Lambda has to send again. None means the batch is done.
type answer struct {
	Failures []failure `json:"batchItemFailures"`
}

type failure struct {
	ID place `json:"itemIdentifier"`
}

type place struct {
	Partition string `json:"partition"` // the topic and the partition's number, as in the batch
	Offset    int64  `json:"offset"`
}

// batch delivers events from one topic to one subscription. If it doesn't know the
// subscription, an apply may be halfway through, so it lets Lambda try again.
func (r reader) batch(ctx context.Context, alias string, raw []byte) (any, error) {
	var in struct{ Records map[string][]record }
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("read the batch: %w", err)
	}
	out := answer{Failures: []failure{}}
	var events []awslambda.Event
	var places []place
	topic := ""
	for _, partition := range slices.Sorted(maps.Keys(in.Records)) {
		for _, rec := range in.Records[partition] {
			topic = rec.Topic
			events = append(events, awslambda.Event{Body: rec.Value, Place: map[string]any{"topic": rec.Topic, "partition": rec.Partition, "offset": rec.Offset}})
			places = append(places, place{partition, rec.Offset})
		}
	}
	if len(events) == 0 {
		return out, nil
	}
	route, ok := r.routes[alias]
	if !ok {
		return nil, fmt.Errorf("no subscription uses the alias %q", alias)
	}
	i := slices.IndexFunc(route.Sources, func(s string) bool { return topicName(r.Deployment, s) == topic })
	if i < 0 {
		return nil, fmt.Errorf("subscription %q doesn't read %s", route.Name, topic)
	}
	for _, left := range r.Batch(ctx, route, route.Sources[i], events) {
		out.Failures = append(out.Failures, failure{places[left]})
	}
	return out, nil
}
