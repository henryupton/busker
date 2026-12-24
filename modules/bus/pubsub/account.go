package pubsub

import (
	"context"
	"time"

	"google.golang.org/api/iam/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

// accountHandler manages the service account that the worker runs as. Pub/Sub uses the same
// one to call the worker. Service accounts can't have labels, so its description says whose
// it is.
type accountHandler struct{ *session }

func (h accountHandler) path() string {
	return "projects/" + h.Project + "/serviceAccounts/" + accountEmail(h.Scope)
}

func (h accountHandler) description() string {
	return "Runs busker's worker. " + gcpkit.OwnerLabel + "=" + h.Deployment
}

func (h accountHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	account, err := h.accounts.Get(h.path()).Context(ctx).Do()
	if err != nil {
		return nil, gcpkit.Gone(err)
	}
	name := accountID(deployment)
	if account.Description != h.description() {
		return nil, reconcile.ErrNotOurs{Kind: "service-account", Name: name}
	}
	return []busker.Resource{kit.Resource("service-account", name, accountSpec{Drift: kit.Drift(map[string]bool{"disabled": !account.Disabled})})}, nil
}

func (h accountHandler) Create(ctx context.Context, desired busker.Resource) error {
	_, err := h.accounts.Create("projects/"+h.Project, &iam.CreateServiceAccountRequest{
		AccountId: desired.Name, ServiceAccount: &iam.ServiceAccount{DisplayName: desired.Name, Description: h.description()},
	}).Context(ctx).Do()
	return err
}

func (h accountHandler) Update(ctx context.Context, _, _ busker.Resource) error {
	_, err := h.accounts.Enable(h.path(), &iam.EnableServiceAccountRequest{}).Context(ctx).Do()
	return err
}

// Delete checks for a few seconds that the account has gone, because Google can still list it
// for that long. The next plan would try to delete it again.
func (h accountHandler) Delete(ctx context.Context, _ busker.Resource) error {
	if _, err := h.accounts.Delete(h.path()).Context(ctx).Do(); gcpkit.Gone(err) != nil {
		return err
	}
	return kit.Steady(ctx, time.Second, 2*time.Minute, func() (bool, error) {
		_, err := h.accounts.Get(h.path()).Context(ctx).Do()
		return err != nil, gcpkit.Gone(err)
	})
}
