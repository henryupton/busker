package pubsub

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/api/pubsub/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// subscriptionHandler manages push subscriptions, which are what make Pub/Sub call the worker.
type subscriptionHandler struct{ *session }

func (h subscriptionHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	found, err := h.subscriptions(ctx, 3)
	if err != nil {
		return nil, err
	}
	endpoint, err := h.endpoint(ctx)
	if err != nil {
		return nil, err
	}
	return kit.Each(ctx, found, func(_ context.Context, sub *pubsub.Subscription) (*busker.Resource, error) {
		name := gcpkit.LastPart(sub.Name)
		labels, err := h.Unlabel("subscription", name, sub.Labels)
		if err != nil {
			return nil, err
		}
		push := sub.PushConfig
		r := kit.Resource("subscription", name, subscriptionSpec{
			Topic: gcpkit.LastPart(sub.Topic), RetentionDays: inDays(sub.MessageRetentionDuration), Labels: labels,
			Drift: kit.Drift(map[string]bool{
				"endpoint": endpoint != "" && push.PushEndpoint == endpoint && push.NoWrapper == nil,
				"account":  push.OidcToken != nil && push.OidcToken.ServiceAccountEmail == accountEmail(h.Scope),
				"timeout":  sub.AckDeadlineSeconds == int64(pushTimeout.Seconds()),
				"expiry":   neverExpires(sub),
			}),
		})
		return &r, nil
	})
}

// subscriptions lists a deployment's subscriptions whose names have n parts.
func (s *session) subscriptions(ctx context.Context, n int) ([]*pubsub.Subscription, error) {
	var out []*pubsub.Subscription
	err := s.pubsub.Projects.Subscriptions.List("projects/"+s.Project).PageSize(1000).Pages(ctx, func(page *pubsub.ListSubscriptionsResponse) error {
		for _, sub := range page.Subscriptions {
			if p, ok := parts(s.Deployment, gcpkit.LastPart(sub.Name)); ok && len(p) == n {
				if sub.PushConfig == nil {
					sub.PushConfig = &pubsub.PushConfig{}
				}
				out = append(out, sub)
			}
		}
		return nil
	})
	return out, err
}

// neverExpires is false for Pub/Sub's default, which deletes a subscription after 31 quiet days.
func neverExpires(sub *pubsub.Subscription) bool {
	return sub.ExpirationPolicy != nil && sub.ExpirationPolicy.Ttl == ""
}

func (h subscriptionHandler) subscription(ctx context.Context, name string, spec subscriptionSpec) (*pubsub.Subscription, error) {
	endpoint, err := h.endpoint(ctx)
	if err != nil {
		return nil, err
	}
	if endpoint == "" {
		return nil, fmt.Errorf("there's no worker to deliver with")
	}
	return &pubsub.Subscription{
		Name: h.subscriptionPath(name), Topic: h.topicPath(spec.Topic), Labels: h.Labels(spec.Labels),
		EnableMessageOrdering: strings.HasSuffix(name, "--"+inOrder), AckDeadlineSeconds: int64(pushTimeout.Seconds()),
		MessageRetentionDuration: days(spec.RetentionDays), ExpirationPolicy: &pubsub.ExpirationPolicy{},
		PushConfig: &pubsub.PushConfig{PushEndpoint: endpoint, OidcToken: &pubsub.OidcToken{ServiceAccountEmail: accountEmail(h.Scope)}},
	}, nil
}

// Create takes over from the subscription's twin, if there is one, so that turning ordering
// on or off doesn't lose events that haven't been delivered yet. Some might be sent twice.
func (h subscriptionHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[subscriptionSpec](desired)
	if err != nil {
		return err
	}
	sub, err := h.subscription(ctx, desired.Name, spec)
	if err != nil {
		return err
	}
	api := h.pubsub.Projects
	snapshot := "projects/" + h.Project + "/snapshots/" + desired.Name
	_, err = api.Snapshots.Create(snapshot, &pubsub.CreateSnapshotRequest{Subscription: h.subscriptionPath(twin(desired.Name)), Labels: h.Labels(nil)}).Context(ctx).Do()
	if gcpkit.Gone(err) != nil {
		return err
	}
	takeOver := err == nil
	if takeOver {
		defer api.Snapshots.Delete(snapshot).Context(context.WithoutCancel(ctx)).Do() // Google deletes it within a week anyway
	}
	if err := h.retry(ctx, func() error {
		_, err := api.Subscriptions.Create(sub.Name, sub).Context(ctx).Do()
		return err
	}); err != nil || !takeOver {
		return err
	}
	_, err = api.Subscriptions.Seek(sub.Name, &pubsub.SeekRequest{Snapshot: snapshot}).Context(ctx).Do()
	return err
}

func twin(name string) string {
	if start, ok := strings.CutSuffix(name, "--"+inOrder); ok {
		return start + "--" + anyOrder
	}
	return strings.TrimSuffix(name, "--"+anyOrder) + "--" + inOrder
}

func (h subscriptionHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	spec, err := kit.SpecOf[subscriptionSpec](desired)
	if err != nil {
		return err
	}
	sub, err := h.subscription(ctx, desired.Name, spec)
	if err != nil {
		return err
	}
	return h.retry(ctx, func() error {
		_, err := h.pubsub.Projects.Subscriptions.Patch(sub.Name, &pubsub.UpdateSubscriptionRequest{
			Subscription: sub, UpdateMask: "labels,ackDeadlineSeconds,messageRetentionDuration,expirationPolicy,pushConfig",
		}).Context(ctx).Do()
		return err
	})
}

func (h subscriptionHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.pubsub.Projects.Subscriptions.Delete(h.subscriptionPath(live.Name)).Context(ctx).Do()
	return gcpkit.Gone(err)
}
