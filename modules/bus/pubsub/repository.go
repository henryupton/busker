package pubsub

import (
	"context"
	"reflect"
	"time"

	"google.golang.org/api/artifactregistry/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// repositoryHandler manages the image repository that Cloud Run gets the worker from.
type repositoryHandler struct{ *session }

// cleanup deletes all but the newest images. Cloud Run keeps its own copy of the one in use.
var cleanup = map[string]artifactregistry.CleanupPolicy{
	"delete-old": {Id: "delete-old", Action: "DELETE", Condition: &artifactregistry.CleanupPolicyCondition{TagState: "ANY"}},
	"keep-new":   {Id: "keep-new", Action: "KEEP", MostRecentVersions: &artifactregistry.CleanupPolicyMostRecentVersions{KeepCount: 5}},
}

func (h repositoryHandler) path() string {
	return h.locationPath() + "/repositories/" + repositoryName(h.Deployment)
}

func (h repositoryHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	found, err := h.repositories.Get(h.path()).Context(ctx).Do()
	if err != nil {
		return nil, gcpkit.Gone(err)
	}
	name := repositoryName(deployment)
	labels, err := h.Unlabel("repository", name, found.Labels)
	if err != nil {
		return nil, err
	}
	return []busker.Resource{kit.Resource("repository", name, repositorySpec{Labels: labels, Drift: kit.Drift(map[string]bool{
		"cleanup": reflect.DeepEqual(found.CleanupPolicies, cleanup) && !found.CleanupPolicyDryRun,
	})})}, nil
}

func (h repositoryHandler) repository(desired busker.Resource) (*artifactregistry.Repository, error) {
	spec, err := kit.SpecOf[repositorySpec](desired)
	return &artifactregistry.Repository{
		Format: "DOCKER", Description: "Holds busker's worker", Labels: h.Labels(spec.Labels), CleanupPolicies: cleanup,
	}, err
}

func (h repositoryHandler) Create(ctx context.Context, desired busker.Resource) error {
	r, err := h.repository(desired)
	if err != nil {
		return err
	}
	if _, err := h.repositories.Create(h.locationPath(), r).RepositoryId(desired.Name).Context(ctx).Do(); err != nil {
		return err
	}
	return h.wait(ctx, true)
}

func (h repositoryHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	r, err := h.repository(desired)
	if err != nil {
		return err
	}
	r.ForceSendFields = []string{"CleanupPolicyDryRun"}
	_, err = h.repositories.Patch(h.path(), r).UpdateMask("labels,cleanupPolicies,cleanupPolicyDryRun").Context(ctx).Do()
	return err
}

func (h repositoryHandler) Delete(ctx context.Context, _ busker.Resource) error {
	if _, err := h.repositories.Delete(h.path()).Context(ctx).Do(); err != nil {
		return gcpkit.Gone(err)
	}
	return h.wait(ctx, false)
}

func (h repositoryHandler) wait(ctx context.Context, there bool) error {
	return kit.Until(ctx, 2*time.Minute, func() (bool, error) {
		_, err := h.repositories.Get(h.path()).Context(ctx).Do()
		return (err == nil) == there, gcpkit.Gone(err)
	})
}
