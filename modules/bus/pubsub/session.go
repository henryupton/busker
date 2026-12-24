package pubsub

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"google.golang.org/api/artifactregistry/v1"
	"google.golang.org/api/iam/v1"
	"google.golang.org/api/option"
	"google.golang.org/api/pubsub/v1"
	"google.golang.org/api/run/v2"
	"google.golang.org/api/secretmanager/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/image"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

// session is everything the handlers share: where they work, and the Google clients.
type session struct {
	gcpkit.Scope
	worker busker.Worker
	wanted []string // the secrets that the YAML names

	http         *http.Client
	pubsub       *pubsub.Service
	run          *run.Service
	accounts     *iam.ProjectsServiceAccountsService
	repositories *artifactregistry.ProjectsLocationsRepositoriesService
	secrets      *secretmanager.ProjectsSecretsService
}

func open(ctx context.Context, b busker.Broker) (*session, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	client, err := gcpkit.NewClient(ctx, c.Project)
	if err != nil {
		return nil, err
	}
	return newSession(ctx, b, client)
}

func newSession(ctx context.Context, b busker.Broker, client *http.Client) (*session, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	s := &session{Scope: gcpkit.Scope{Project: c.Project, Region: c.Region, Deployment: b.Bus.Name}, worker: b.Worker, wanted: secretsOf(b.Routes, c.Project), http: client}
	with := option.WithHTTPClient(client)
	if s.pubsub, err = pubsub.NewService(ctx, with); err != nil {
		return nil, err
	}
	if s.run, err = run.NewService(ctx, with); err != nil {
		return nil, err
	}
	accounts, err := iam.NewService(ctx, with)
	if err != nil {
		return nil, err
	}
	repositories, err := artifactregistry.NewService(ctx, with)
	if err != nil {
		return nil, err
	}
	secrets, err := secretmanager.NewService(ctx, with)
	if err != nil {
		return nil, err
	}
	s.accounts, s.repositories, s.secrets = accounts.Projects.ServiceAccounts, repositories.Projects.Locations.Repositories, secrets.Projects.Secrets
	return s, nil
}

// kinds is in creation order. The service account comes first, because a policy can't name
// one that doesn't exist.
func (s *session) kinds() []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "service-account", Handler: accountHandler{s}},
		{Name: "topic", Handler: topicHandler{s}, Together: true},
		{Name: "dead-letter", Handler: deadLetterHandler{s}, Together: true},
		{Name: "repository", Handler: repositoryHandler{s}},
		{Name: "secret-access", Handler: secretAccessHandler{s}, Together: true},
		{Name: "service", Handler: serviceHandler{s}},
		{Name: "subscription", Handler: subscriptionHandler{s}, Together: true},
	}
}

func (s *session) topicPath(name string) string { return "projects/" + s.Project + "/topics/" + name }
func (s *session) subscriptionPath(name string) string {
	return "projects/" + s.Project + "/subscriptions/" + name
}
func (s *session) locationPath() string { return "projects/" + s.Project + "/locations/" + s.Region }
func (s *session) servicePath() string {
	return s.locationPath() + "/services/" + serviceName(s.Deployment)
}

func (s *session) registry() image.Registry {
	return image.Registry{Client: s.http, URL: "https://" + s.registryHost() + "/v2/" + s.imagePath()}
}
func (s *session) registryHost() string { return s.Region + "-docker.pkg.dev" }
func (s *session) imagePath() string {
	return s.Project + "/" + repositoryName(s.Deployment) + "/worker"
}

const (
	topicsURL   = "https://pubsub.googleapis.com/v1/"
	servicesURL = "https://run.googleapis.com/v2/"
	secretsURL  = "https://secretmanager.googleapis.com/v1/"
)

// retry gives Google time to notice a service account that has only just been made.
func (s *session) retry(ctx context.Context, do func() error) error {
	return kit.Retry(ctx, time.Minute, func(err error) bool {
		return gcpkit.IsStatus(err, http.StatusBadRequest, http.StatusNotFound) && strings.Contains(err.Error(), "does not exist")
	}, do)
}

func (s *session) setPolicy(ctx context.Context, resource string, p gcpkit.Policy) error {
	return s.retry(ctx, func() error { return gcpkit.SetPolicy(ctx, s.http, resource, p) })
}

// checkSecrets finds a misspelt secret before every event that needs it is dead-lettered.
func (s *session) checkSecrets(ctx context.Context, routes []busker.Route) error {
	for _, path := range secretsOf(routes, s.Project) {
		if _, err := s.secrets.Get(path).Context(ctx).Do(); err != nil {
			return fmt.Errorf("secret %s: %w", path, err)
		}
	}
	return nil
}

// Durations in Google's APIs are strings like 86400s.
func days(n int) string { return fmt.Sprintf("%ds", n*24*60*60) }

func inDays(duration string) int {
	d, err := time.ParseDuration(duration)
	if err != nil {
		return 0
	}
	return int(d / (24 * time.Hour))
}
