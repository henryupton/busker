package pubsub

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"

	"google.golang.org/api/option"
	"google.golang.org/api/pubsub/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/publish"
	"github.com/henryupton/busker/modules/internal/gcpkit"
)

func (Bus) Publisher(ctx context.Context, b busker.Bus) (busker.Publisher, error) {
	c, err := busker.DecodeWith[Config](b.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	return NewPublisher(ctx, c.Project, c.Region, b.Name)
}

// NewPublisher publishes to the topics of the bus called name, in the project and region it
// was created in. It uses Google's usual credentials. It keeps events with the same subject
// in order, and its error names the first event that wasn't published.
func NewPublisher(ctx context.Context, project, region, name string) (busker.Publisher, error) {
	client, err := gcpkit.NewClient(ctx, project)
	if err != nil {
		return nil, err
	}
	return newPublisher(ctx, client, gcpkit.Scope{Project: project, Region: region, Deployment: name})
}

// newPublisher uses the region's own address, because Pub/Sub only keeps events in order if
// they're all published in one region.
func newPublisher(ctx context.Context, client *http.Client, bus gcpkit.Scope) (busker.Publisher, error) {
	api, err := pubsub.NewService(ctx, option.WithHTTPClient(client), option.WithEndpoint("https://"+bus.Region+"-pubsub.googleapis.com/"))
	if err != nil {
		return nil, err
	}
	return publisher{bus, func(ctx context.Context, topic string, batch []*pubsub.PubsubMessage) error {
		_, err := api.Projects.Topics.Publish(topic, &pubsub.PublishRequest{Messages: batch}).Context(ctx).Do()
		return err
	}}, nil
}

type publisher struct {
	bus  gcpkit.Scope
	send func(ctx context.Context, topic string, batch []*pubsub.PubsubMessage) error
}

func (p publisher) Publish(ctx context.Context, events ...busker.Event) error {
	var order []string
	topics := map[string][]publish.Entry[*pubsub.PubsubMessage]{} // by source
	for _, e := range events {
		if err := e.Validate(); err != nil {
			return err
		}
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("event %s: %w", e.ID, err)
		}
		if topics[e.Source] == nil {
			order = append(order, e.Source)
		}
		body := base64.StdEncoding.EncodeToString(data)
		key := orderingKey(e.Subject)
		topics[e.Source] = append(topics[e.Source], publish.Entry[*pubsub.PubsubMessage]{
			ID: e.ID, Group: key, Size: len(body) + len(key), Body: &pubsub.PubsubMessage{Data: body, OrderingKey: key},
		})
	}
	for _, source := range order {
		topic := "projects/" + p.bus.Project + "/topics/" + topicName(p.bus.Deployment, source)
		bus := publish.Bus[*pubsub.PubsubMessage]{Name: "Pub/Sub", MaxEntries: 1000, MaxRequest: maxPublish, MaxEntry: maxPublish,
			// Pub/Sub accepts a whole request or none of it, so there are no refusals.
			Send: func(ctx context.Context, batch []*pubsub.PubsubMessage) ([]*publish.Refusal, error) {
				return nil, p.send(ctx, topic, batch)
			}}
		if err := bus.Publish(ctx, topics[source]); err != nil {
			return err
		}
	}
	return nil
}

const (
	maxPublish     = 9_500_000 // bytes in base64. Pub/Sub allows 10 MB with everything else in the request
	maxOrderingKey = 1024      // bytes
)

// orderingKey keeps a subject's events in order.
func orderingKey(subject string) string {
	if len(subject) <= maxOrderingKey {
		return subject
	}
	sum := sha256.Sum256([]byte(subject))
	return hex.EncodeToString(sum[:])
}
