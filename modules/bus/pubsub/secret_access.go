package pubsub

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// secretAccessHandler lets the worker read the secrets that destinations name. The secrets
// aren't busker's, so it adds itself to each one's policy and leaves the rest alone.
type secretAccessHandler struct{ *session }

const secretRole = "roles/secretmanager.secretAccessor"

func (h secretAccessHandler) member() string { return "serviceAccount:" + accountEmail(h.Scope) }

// List looks at the secrets in the YAML, and those the live worker says it was given.
func (h secretAccessHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	live, err := h.service(ctx)
	if err != nil {
		return nil, err
	}
	names := slices.Clone(h.wanted)
	if live != nil && live.Annotations[secretsNote] != "" {
		names = append(names, strings.Split(live.Annotations[secretsNote], ",")...)
	}
	return kit.Each(ctx, slices.Compact(slices.Sorted(slices.Values(names))), func(ctx context.Context, name string) (*busker.Resource, error) {
		policy, err := gcpkit.GetPolicy(ctx, h.http, secretsURL+name)
		if err != nil || !policy.Has(secretRole, h.member()) {
			return nil, gcpkit.Gone(err)
		}
		r := kit.Resource("secret-access", name, struct{}{})
		return &r, nil
	})
}

func (h secretAccessHandler) Create(ctx context.Context, desired busker.Resource) error {
	return h.set(ctx, desired.Name, true)
}

// Update isn't called, because there's nothing about access that can differ.
func (h secretAccessHandler) Update(context.Context, busker.Resource, busker.Resource) error {
	return nil
}

func (h secretAccessHandler) Delete(ctx context.Context, live busker.Resource) error {
	return gcpkit.Gone(h.set(ctx, live.Name, false))
}

// set starts again if someone else changes the policy at the same time.
func (h secretAccessHandler) set(ctx context.Context, name string, granted bool) error {
	return kit.Retry(ctx, time.Minute, func(err error) bool { return gcpkit.IsStatus(err, http.StatusConflict) }, func() error {
		policy, err := gcpkit.GetPolicy(ctx, h.http, secretsURL+name)
		if err != nil {
			return err
		}
		return h.setPolicy(ctx, secretsURL+name, policy.With(secretRole, h.member(), granted))
	})
}
