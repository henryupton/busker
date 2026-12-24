package pubsub

import (
	"context"
	"slices"
	"strings"

	"google.golang.org/api/pubsub/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

const publisherRole = "roles/pubsub.publisher"

// topicHandler manages the sources' topics. Each has a policy that lets its source's service
// account publish.
type topicHandler struct{ *session }

func (h topicHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	found, err := h.topics(ctx, 1)
	if err != nil {
		return nil, err
	}
	return kit.Each(ctx, found, func(ctx context.Context, t *pubsub.Topic) (*busker.Resource, error) {
		name := gcpkit.LastPart(t.Name)
		labels, err := h.Unlabel("topic", name, t.Labels)
		if err != nil {
			return nil, err
		}
		policy, err := gcpkit.GetPolicy(ctx, h.http, topicsURL+t.Name)
		if err != nil {
			return nil, gcpkit.Gone(err)
		}
		publisher, ok := policy.Grantee(publisherRole)
		r := kit.Resource("topic", name, topicSpec{
			RetentionDays: inDays(t.MessageRetentionDuration), Publisher: publisher, Labels: labels,
			Drift: kit.Drift(map[string]bool{"policy": ok, "region": h.inRegion(t)}),
		})
		r.HoldsData = true
		return &r, nil
	})
}

// topics lists a deployment's topics whose names have n parts.
func (s *session) topics(ctx context.Context, n int) ([]*pubsub.Topic, error) {
	var out []*pubsub.Topic
	err := s.pubsub.Projects.Topics.List("projects/"+s.Project).PageSize(1000).Pages(ctx, func(page *pubsub.ListTopicsResponse) error {
		for _, t := range page.Topics {
			if p, ok := parts(s.Deployment, gcpkit.LastPart(t.Name)); ok && len(p) == n {
				out = append(out, t)
			}
		}
		return nil
	})
	return out, err
}

func (s *session) inRegion(t *pubsub.Topic) bool {
	return t.MessageStoragePolicy != nil && slices.Equal(t.MessageStoragePolicy.AllowedPersistenceRegions, []string{s.Region})
}

func (h topicHandler) topic(name string, spec topicSpec) *pubsub.Topic {
	return &pubsub.Topic{
		Name: h.topicPath(name), Labels: h.Labels(spec.Labels), MessageRetentionDuration: days(spec.RetentionDays),
		MessageStoragePolicy: &pubsub.MessageStoragePolicy{AllowedPersistenceRegions: []string{h.Region}},
	}
}

func (h topicHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[topicSpec](desired)
	if err != nil {
		return err
	}
	if _, err := h.pubsub.Projects.Topics.Create(h.topicPath(desired.Name), h.topic(desired.Name, spec)).Context(ctx).Do(); err != nil {
		return err
	}
	if spec.Publisher == "" {
		return nil
	}
	return h.setPolicy(ctx, topicsURL+h.topicPath(desired.Name), gcpkit.Grant(publisherRole, spec.Publisher))
}

func (h topicHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[topicSpec](live)
	if err != nil {
		return err
	}
	spec, err := kit.SpecOf[topicSpec](desired)
	if err != nil {
		return err
	}
	// The policy goes first, so that turning a source off takes effect even if the rest fails.
	if was.Publisher != spec.Publisher || strings.Contains(was.Drift, "policy") {
		if err := h.setPolicy(ctx, topicsURL+h.topicPath(desired.Name), gcpkit.Grant(publisherRole, spec.Publisher)); err != nil {
			return err
		}
	}
	_, err = h.pubsub.Projects.Topics.Patch(h.topicPath(desired.Name), &pubsub.UpdateTopicRequest{
		Topic: h.topic(desired.Name, spec), UpdateMask: "labels,messageRetentionDuration,messageStoragePolicy",
	}).Context(ctx).Do()
	return err
}

func (h topicHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.pubsub.Projects.Topics.Delete(h.topicPath(live.Name)).Context(ctx).Do()
	return gcpkit.Gone(err)
}
