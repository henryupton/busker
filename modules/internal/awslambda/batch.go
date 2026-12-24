package awslambda

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
)

// Event is one event as it came off the bus. Place finds it there again, for logs and dead
// letters.
type Event struct {
	Body  []byte
	Place map[string]any
}

// Deliverer is what the worker does with a batch, whichever bus it came from.
type Deliverer struct {
	awskit.Scope
	Deliver busker.DeliverFunc
	Send    func(ctx context.Context, queueARN, body string) error // to a dead-letter queue
}

// Batch delivers one source's events to one subscription, and returns the positions of those
// that have to come round again.
func (d Deliverer) Batch(ctx context.Context, route busker.Route, source string, events []Event) []int {
	groups := make([]string, len(events))
	for i, e := range events {
		groups[i] = strconv.Itoa(i)
		if route.Ordered {
			var in struct{ Subject string }
			_ = json.Unmarshal(e.Body, &in) // deliver reports anything that's wrong with it
			groups[i] = in.Subject
		}
	}
	const toDeadLetter = 10 * time.Second
	return Each(ctx, groups, route.LongestDelivery()+toDeadLetter, func(ctx context.Context, i int) error {
		return d.one(ctx, route, source, events[i])
	})
}

// one returns an error if the event has to come round again.
func (d Deliverer) one(ctx context.Context, route busker.Route, source string, e Event) error {
	log := slog.With("subscription", route.Name)
	for _, k := range slices.Sorted(maps.Keys(e.Place)) {
		log = log.With(k, e.Place[k])
	}
	var in struct{ Source string }
	if _ = json.Unmarshal(e.Body, &in); in.Source != source {
		log.Warn("dropped an event that says it's from another source", "source", in.Source)
		return nil
	}
	err := d.Deliver(ctx, route.Name, e.Body)
	var gaveUp *busker.DeliveryError
	if !errors.As(err, &gaveUp) {
		return err
	}
	log.Warn("couldn't deliver an event, so it's going to the dead-letter queue", "attempts", gaveUp.Attempts, "error", gaveUp.Error())
	body, err := deadLetterFor(route.Name, e, gaveUp)
	if err != nil {
		return err
	}
	if err := d.Send(ctx, d.ARN("sqs", awskit.DeadLetterName(d.Deployment, route.Name)), body); err != nil {
		log.Error("couldn't write to the dead-letter queue, so Lambda will send the event again", "error", err.Error())
		return err
	}
	return nil
}

// DeadLetter is what goes in the queue, along with the event's place.
type DeadLetter struct {
	Subscription string          `json:"subscription"`
	Reason       string          `json:"reason"`
	Attempts     int             `json:"attempts"`
	Time         time.Time       `json:"time"`
	Event        json.RawMessage `json:"event,omitempty"`
}

const (
	maxMessage = 1 << 20 // bytes, the most SQS takes
	maxReason  = 2000
)

func deadLetterFor(route string, e Event, why *busker.DeliveryError) (string, error) {
	reason := []rune(why.Error())
	d := DeadLetter{Subscription: route, Reason: string(reason[:min(len(reason), maxReason)]), Attempts: why.Attempts, Time: time.Now().UTC(), Event: e.Body}
	raw, err := d.with(e.Place)
	if err == nil && len(raw) > maxMessage {
		d.Event, d.Reason = nil, "the event is too big for the queue, so it's only on the bus. "+d.Reason
		raw, err = d.with(e.Place)
	}
	return string(raw), err
}

func (d DeadLetter) with(place map[string]any) ([]byte, error) {
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if d.Event != nil {
		out["event"] = d.Event // as it was, because a float can't hold every number
	}
	maps.Copy(out, place)
	return json.Marshal(out)
}
