package kinesis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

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
	client := sqs.NewFromConfig(cfg)
	r := newReader(b, deliver, func(ctx context.Context, queueARN, body string) error {
		return awskit.SendTo(ctx, client, queueARN, &sqs.SendMessageInput{MessageBody: &body})
	})
	return awslambda.Serve(ctx, r.batch)
}

type reader struct {
	deployment string
	routes     map[string]busker.Route // by consumer name
	deliver    busker.DeliverFunc
	send       func(ctx context.Context, queueARN, body string) error
}

func newReader(b busker.Broker, deliver busker.DeliverFunc, send func(context.Context, string, string) error) reader {
	r := reader{b.Bus.Name, map[string]busker.Route{}, deliver, send}
	for _, route := range b.Routes {
		r.routes[consumerName(b.Bus.Name, route.Name)] = route
	}
	return r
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
func (r reader) batch(ctx context.Context, raw []byte) (any, error) {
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
	i := slices.IndexFunc(route.Sources, func(s string) bool { return streamName(r.deployment, s) == stream })
	if i < 0 {
		return nil, fmt.Errorf("subscription %q doesn't read %s", route.Name, stream)
	}
	source := route.Sources[i]

	groups := make([]string, len(in.Records))
	for i, rec := range in.Records {
		groups[i] = rec.Kinesis.SequenceNumber
		if route.Ordered {
			var e struct{ Subject string }
			_ = json.Unmarshal(rec.Kinesis.Data, &e) // deliver reports anything that's wrong with it
			groups[i] = e.Subject
		}
	}
	const toDeadLetter = 10 * time.Second
	first := awslambda.Each(ctx, groups, route.LongestDelivery()+toDeadLetter, func(ctx context.Context, i int) error {
		return r.one(ctx, route, source, stream, in.Records[i])
	})
	out := answer{Failures: []failure{}}
	if first >= 0 {
		out.Failures = append(out.Failures, failure{in.Records[first].Kinesis.SequenceNumber})
	}
	return out, nil
}

// one returns an error if the event has to come round again.
func (r reader) one(ctx context.Context, route busker.Route, source, stream string, rec record) error {
	event := rec.Kinesis.Data
	log := slog.With("subscription", route.Name, "stream", stream, "sequence_number", rec.Kinesis.SequenceNumber)
	var e struct{ Source string }
	if _ = json.Unmarshal(event, &e); e.Source != source {
		log.Warn("dropped an event that says it's from another source", "source", e.Source)
		return nil
	}
	err := r.deliver(ctx, route.Name, event)
	var gaveUp *busker.DeliveryError
	if !errors.As(err, &gaveUp) {
		return err
	}
	log.Warn("couldn't deliver an event, so it's going to the dead-letter queue", "attempts", gaveUp.Attempts, "error", gaveUp.Error())
	body, err := deadLetterFor(route.Name, stream, rec, gaveUp)
	if err != nil {
		return err
	}
	queue := awskit.Scope{Region: awskit.ARNField(rec.EventSourceARN, 3), Account: awskit.ARNField(rec.EventSourceARN, 4)}
	if err := r.send(ctx, queue.ARN("sqs", deadLetterName(r.deployment, route.Name)), body); err != nil {
		log.Error("couldn't write to the dead-letter queue, so Lambda will send the event again", "error", err.Error())
		return err
	}
	return nil
}

// deadLetter is what goes in the queue. The sequence number finds the event in the stream,
// for as long as the stream keeps it.
type deadLetter struct {
	Subscription   string          `json:"subscription"`
	Reason         string          `json:"reason"`
	Attempts       int             `json:"attempts"`
	Time           time.Time       `json:"time"`
	Stream         string          `json:"stream"`
	SequenceNumber string          `json:"sequence_number"`
	Event          json.RawMessage `json:"event,omitempty"`
}

const (
	maxMessage = 1 << 20 // bytes, the most SQS takes
	maxReason  = 2000
)

func deadLetterFor(route, stream string, rec record, why *busker.DeliveryError) (string, error) {
	reason := []rune(why.Error())
	d := deadLetter{
		Subscription: route, Reason: string(reason[:min(len(reason), maxReason)]), Attempts: why.Attempts, Time: time.Now().UTC(),
		Stream: stream, SequenceNumber: rec.Kinesis.SequenceNumber, Event: rec.Kinesis.Data,
	}
	raw, err := json.Marshal(d)
	if err == nil && len(raw) > maxMessage {
		d.Event, d.Reason = nil, "the event is too big for the queue, so it's only in the stream. "+d.Reason
		raw, err = json.Marshal(d)
	}
	return string(raw), err
}
