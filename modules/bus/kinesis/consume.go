package kinesis

import (
	"context"
	"encoding/json"
	"fmt"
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
	routes map[string]busker.Route // by consumer name
}

func newReader(b busker.Broker, deliver busker.DeliverFunc, send func(context.Context, string, string) error) (reader, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return reader{}, fmt.Errorf("with: %w", err)
	}
	scope := awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Bus.Name}
	r := reader{awslambda.Deliverer{Scope: scope, Deliver: deliver, Send: send}, map[string]busker.Route{}}
	for _, route := range b.Routes {
		r.routes[consumerName(b.Bus.Name, route.Name)] = route
	}
	return r, nil
}

// record is one event as Lambda gives it.
type record struct {
	EventSourceARN string
	Kinesis        struct {
		SequenceNumber string
		Data           []byte
	}
}

// answer tells Lambda where to carry on from. No failures means the batch is done.
type answer struct {
	Failures []failure `json:"batchItemFailures"`
}

type failure struct {
	ID string `json:"itemIdentifier"`
}

// batch delivers events from one stream to one subscription. If it doesn't know the
// subscription, an apply may be halfway through, so it lets Lambda try again.
func (r reader) batch(ctx context.Context, _ string, raw []byte) (any, error) {
	var in struct{ Records []record }
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, fmt.Errorf("read the batch: %w", err)
	}
	if len(in.Records) == 0 {
		return answer{Failures: []failure{}}, nil
	}
	arn := in.Records[0].EventSourceARN
	stream, consumer := namesIn(arn)
	route, ok := r.routes[consumer]
	if !ok {
		return nil, fmt.Errorf("no subscription uses %s", arn)
	}
	i := slices.IndexFunc(route.Sources, func(s string) bool { return streamName(r.Deployment, s) == stream })
	if i < 0 {
		return nil, fmt.Errorf("subscription %q doesn't read %s", route.Name, stream)
	}
	var events []awslambda.Event
	for _, rec := range in.Records {
		events = append(events, awslambda.Event{Body: rec.Kinesis.Data, Place: map[string]any{"stream": stream, "sequence_number": rec.Kinesis.SequenceNumber}})
	}
	out := answer{Failures: []failure{}}
	// Lambda sends everything from the first failure again.
	if left := r.Batch(ctx, route, route.Sources[i], events); len(left) > 0 {
		out.Failures = append(out.Failures, failure{in.Records[left[0]].Kinesis.SequenceNumber})
	}
	return out, nil
}
