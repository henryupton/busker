package pubsub

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/api/pubsub/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// deadLetterHandler manages dead-letter queues. A queue is a topic, which the worker
// publishes to, and a subscription with the same name, which holds the events until someone
// reads them. Pub/Sub can't say for certain that a subscription is empty, so busker treats
// each one as if it holds events.
type deadLetterHandler struct{ *session }

const deadLetterDays = 14

func (h deadLetterHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	topics, err := h.topics(ctx, 2)
	if err != nil {
		return nil, err
	}
	queues, err := h.subscriptions(ctx, 2)
	if err != nil {
		return nil, err
	}
	type pair struct {
		topic *pubsub.Topic
		queue *pubsub.Subscription
	}
	pairs := map[string]pair{}
	for _, t := range topics {
		pairs[gcpkit.LastPart(t.Name)] = pair{topic: t}
	}
	for _, q := range queues {
		name := gcpkit.LastPart(q.Name)
		pairs[name] = pair{pairs[name].topic, q}
	}
	return kit.Each(ctx, slices.Sorted(maps.Keys(pairs)), func(ctx context.Context, name string) (*busker.Resource, error) {
		p := pairs[name]
		spec, ok := deadLetterSpec{}, true
		var labels []map[string]string
		if p.topic != nil {
			labels = append(labels, p.topic.Labels)
			policy, err := gcpkit.GetPolicy(ctx, h.http, topicsURL+p.topic.Name)
			if err != nil {
				return nil, gcpkit.Gone(err)
			}
			spec.Publisher, ok = policy.Grantee(publisherRole)
		}
		if p.queue != nil {
			labels = append(labels, p.queue.Labels)
		}
		for _, l := range labels {
			own, err := h.Unlabel("dead-letter", name, l)
			if err != nil {
				return nil, err
			}
			spec.Labels = own
		}
		spec.Drift = kit.Drift(map[string]bool{
			"topic":  p.topic != nil && h.inRegion(p.topic),
			"policy": ok,
			"queue": p.queue != nil && p.topic != nil && p.queue.Topic == p.topic.Name && maps.Equal(p.queue.Labels, p.topic.Labels) &&
				inDays(p.queue.MessageRetentionDuration) == deadLetterDays && neverExpires(p.queue) && p.queue.PushConfig.PushEndpoint == "",
		})
		r := kit.Resource("dead-letter", name, spec)
		r.HoldsData = true
		return &r, nil
	})
}

func (h deadLetterHandler) topic(name string, spec deadLetterSpec) *pubsub.Topic {
	return &pubsub.Topic{
		Name: h.topicPath(name), Labels: h.Labels(spec.Labels),
		MessageStoragePolicy: &pubsub.MessageStoragePolicy{AllowedPersistenceRegions: []string{h.Region}},
	}
}

func (h deadLetterHandler) queue(name string, spec deadLetterSpec) *pubsub.Subscription {
	return &pubsub.Subscription{
		Name: h.subscriptionPath(name), Topic: h.topicPath(name), Labels: h.Labels(spec.Labels),
		MessageRetentionDuration: days(deadLetterDays), ExpirationPolicy: &pubsub.ExpirationPolicy{}, PushConfig: &pubsub.PushConfig{},
	}
}

func (h deadLetterHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[deadLetterSpec](desired)
	if err != nil {
		return err
	}
	if _, err := h.pubsub.Projects.Topics.Create(h.topicPath(desired.Name), h.topic(desired.Name, spec)).Context(ctx).Do(); err != nil {
		return err
	}
	if _, err := h.pubsub.Projects.Subscriptions.Create(h.subscriptionPath(desired.Name), h.queue(desired.Name, spec)).Context(ctx).Do(); err != nil {
		return err
	}
	if spec.Publisher == "" {
		return nil
	}
	return h.setPolicy(ctx, topicsURL+h.topicPath(desired.Name), gcpkit.Grant(publisherRole, spec.Publisher))
}

// Update also makes the subscription if someone has deleted it. A deleted topic can't be put
// back, because its subscription can't be connected to a new one.
func (h deadLetterHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[deadLetterSpec](live)
	if err != nil {
		return err
	}
	spec, err := kit.SpecOf[deadLetterSpec](desired)
	if err != nil {
		return err
	}
	topic, queue := h.topicPath(desired.Name), h.subscriptionPath(desired.Name)
	reads, err := h.pubsub.Projects.Subscriptions.Get(queue).Context(ctx).Do()
	if gcpkit.Gone(err) != nil {
		return err
	}
	if err == nil && reads.Topic != topic {
		return fmt.Errorf("someone deleted its topic. Read what's left in %s, delete it, then try again", queue)
	}
	missing := err != nil
	if _, err := h.pubsub.Projects.Topics.Patch(topic, &pubsub.UpdateTopicRequest{Topic: h.topic(desired.Name, spec), UpdateMask: "labels,messageStoragePolicy"}).Context(ctx).Do(); err != nil {
		return err
	}
	if missing {
		_, err = h.pubsub.Projects.Subscriptions.Create(queue, h.queue(desired.Name, spec)).Context(ctx).Do()
	} else {
		_, err = h.pubsub.Projects.Subscriptions.Patch(queue, &pubsub.UpdateSubscriptionRequest{
			Subscription: h.queue(desired.Name, spec), UpdateMask: "labels,messageRetentionDuration,expirationPolicy,pushConfig",
		}).Context(ctx).Do()
	}
	if err != nil || was.Publisher == spec.Publisher && !strings.Contains(was.Drift, "policy") {
		return err
	}
	return h.setPolicy(ctx, topicsURL+topic, gcpkit.Grant(publisherRole, spec.Publisher))
}

func (h deadLetterHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, queue := h.pubsub.Projects.Subscriptions.Delete(h.subscriptionPath(live.Name)).Context(ctx).Do()
	_, topic := h.pubsub.Projects.Topics.Delete(h.topicPath(live.Name)).Context(ctx).Do()
	return errors.Join(gcpkit.Gone(queue), gcpkit.Gone(topic))
}
