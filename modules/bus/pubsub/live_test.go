//go:build live

package pubsub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/artifactregistry/v1"
	"google.golang.org/api/pubsub/v1"
	"google.golang.org/api/run/v2"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/conformance"
	"github.com/henryupton/busker/modules/internal/awstest"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

// These tests create real resources and delete them again. fixture says what they need.

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, newHarness(t))
}

// harness publishes in Google Cloud, and receives in AWS with awstest.Sink.
type harness struct {
	*fixture
	module   Bus
	worker   busker.Worker
	sink     *awstest.Sink
	secret   string
	clients  map[string]*http.Client // by source
	deadSeen map[string][]conformance.DeadLetter
}

func newHarness(t *testing.T) *harness {
	f, module := setUp(t)
	f.allow(t, f.alpha)
	f.allow(t, f.beta)
	h := &harness{fixture: f, module: module, worker: awstest.Worker(t), sink: awstest.NewReceiver(t), clients: map[string]*http.Client{}, deadSeen: map[string][]conformance.DeadLetter{}}
	h.secret = f.keep(t, f.prefix, h.sink.Token)
	t.Cleanup(func() { awstest.Destroy(t, module, h.Broker()) }) // in case the suite stopped early
	return h
}

func (h *harness) Module() busker.BusModule { return h.module }

func (h *harness) Broker() busker.Broker {
	b := busker.Broker{Bus: h.bus, Worker: h.worker, Sources: h.sources(), Destinations: []busker.Destination{
		hook("hook", h.sink.URL+"/ok", h.secret), hook("ledger", h.sink.URL+"/ledger", h.secret), hook("broken", h.sink.URL+"/broken", h.secret),
	}}
	for i := range b.Sources {
		b.Sources[i].Events = conformance.Types
	}
	return b
}

// Timing allows for Google taking a few minutes to act on a new permission.
func (h *harness) Timing() conformance.Timing {
	return conformance.Timing{Arrive: 6 * time.Minute, Quiet: 20 * time.Second, Poll: time.Second}
}

func (h *harness) client(ctx context.Context, source string) (*http.Client, error) {
	if h.clients[source] == nil {
		c, err := h.as(ctx, map[string]string{"alpha": h.alpha, "beta": h.beta}[source])
		if err != nil {
			return nil, err
		}
		h.clients[source] = c
	}
	return h.clients[source], nil
}

func (h *harness) PublishAs(ctx context.Context, source string, e busker.Event) error {
	c, err := h.client(ctx, source)
	if err != nil {
		return err
	}
	p, err := newPublisher(ctx, c, h.Scope)
	if err != nil {
		return err
	}
	return p.Publish(ctx, e)
}

// Forge puts an event in another source's topic.
func (h *harness) Forge(ctx context.Context, source string, e busker.Event) error {
	c, err := h.client(ctx, source)
	if err != nil {
		return err
	}
	p, err := newPublisher(ctx, c, h.Scope)
	if err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return p.(publisher).send(ctx, h.topicPath(topicName(h.Deployment, source)), []*pubsub.PubsubMessage{{Data: base64.StdEncoding.EncodeToString(data)}})
}

func (h *harness) Received(ctx context.Context, destination string) ([]json.RawMessage, error) {
	return h.sink.Received(ctx, destination)
}

func (h *harness) DeadLetters(ctx context.Context, route string) ([]conformance.DeadLetter, error) {
	queue := h.subscriptionPath(deadLetterName(h.Deployment, route))
	api := h.pubsub.Projects.Subscriptions
	out, err := api.Pull(queue, &pubsub.PullRequest{MaxMessages: 100, ReturnImmediately: true}).Context(ctx).Do()
	if err != nil {
		return nil, err
	}
	var done []string
	for _, m := range out.ReceivedMessages {
		var d deadLetter
		var e busker.Event
		raw, err := base64.StdEncoding.DecodeString(m.Message.Data)
		if err := errors.Join(err, json.Unmarshal(raw, &d), json.Unmarshal(d.Event, &e)); err != nil {
			return nil, err
		}
		h.deadSeen[route] = append(h.deadSeen[route], conformance.DeadLetter{EventID: e.ID, Attempts: d.Attempts})
		done = append(done, m.AckId)
	}
	if len(done) > 0 {
		_, err = api.Acknowledge(queue, &pubsub.AcknowledgeRequest{AckIds: done}).Context(ctx).Do()
	}
	return h.deadSeen[route], err
}

func TestNotOurs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f, module := setUp(t)
	name := deadLetterName(f.Deployment, "to-hook")
	if _, err := f.pubsub.Projects.Topics.Create(f.topicPath(name), &pubsub.Topic{}).Context(ctx).Do(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.pubsub.Projects.Topics.Delete(f.topicPath(name)).Context(ctx).Do(); err != nil {
			t.Error(err) // also fails if busker had deleted it
		}
	})
	for _, teardown := range []bool{false, true} {
		_, err := module.Plan(ctx, busker.Broker{Bus: f.bus, Teardown: teardown})
		if !errors.Is(err, reconcile.ErrNotOurs{Kind: "dead-letter", Name: name}) {
			t.Errorf("got %v", err)
		}
	}
}

// Google can say that a deleted account exists for a few seconds, on and off. It doesn't
// happen to each one, so this deletes several.
func TestDeletedAccountsStayGone(t *testing.T) {
	t.Parallel()
	f, _ := setUp(t)
	for i := range 8 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			s := *f.session
			s.Deployment = fmt.Sprintf("%s-%d", f.Deployment, i)
			h, account := accountHandler{&s}, kit.Resource("service-account", accountID(s.Deployment), accountSpec{})
			if err := errors.Join(h.Create(ctx, account), h.Delete(ctx, account)); err != nil {
				t.Fatal(err)
			}
			for start := time.Now(); time.Since(start) < 15*time.Second; time.Sleep(200 * time.Millisecond) {
				if left, err := h.List(ctx, s.Deployment); err != nil || len(left) > 0 {
					t.Fatalf("%s after it was deleted: got %v, %v", time.Since(start).Round(time.Millisecond), left, err)
				}
			}
		})
	}
}

func TestLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f, module := setUp(t)
	one, two := f.keep(t, f.prefix+"-1", "x"), f.keep(t, f.prefix+"-2", "x")
	first, second := hook("hook", "https://example.com/events", one), hook("ledger", "https://example.com/ledger", "")
	b := busker.Broker{Bus: f.bus, Worker: awstest.Worker(t), Sources: f.sources(), Destinations: []busker.Destination{first, second}, Routes: []busker.Route{
		{Name: "to-hook", Enabled: true, Sources: []string{"alpha"}, Types: []string{"made"}, Destination: first, Attempts: 5, Payload: map[string]any{"id": "$.id"}, Labels: map[string]string{"team": "crm"}},
		{Name: "to-ledger", Enabled: true, Sources: []string{"alpha", "beta"}, Destination: second, Ordered: true, Attempts: 5},
		{Name: "paused", Enabled: false, Sources: []string{"alpha"}, Destination: first, Attempts: 5},
	}}
	t.Cleanup(func() { awstest.Destroy(t, module, b) })
	expect := func(want ...string) {
		t.Helper()
		awstest.Expect(t, module, b, nil, want...)
	}
	awstest.Apply(t, module, b)
	expect()

	// Everything that can change in place.
	b.Bus.RetentionDays, b.Bus.Labels = 2, map[string]string{"team": "platform"}
	b.Sources[1].Enabled = false
	b.Sources[0].Labels = map[string]string{"owner": "finance"}
	b.Routes[0].Attempts, b.Routes[0].Types, b.Routes[0].Payload = 3, []string{"made", "sold"}, nil
	b.Routes[0].Labels = map[string]string{"owner": "crm"}
	b.Routes[1].Sources = []string{"alpha"}
	expect(
		"update topic alpha (labels,retention_days)",
		"update topic beta (publisher,retention_days)",
		"update dead-letter to-hook--dead (labels)",
		"update repository worker (labels)",
		"update service worker (labels,routes)",
		"update subscription to-hook--alpha--unordered (labels,retention_days)",
		"update subscription to-ledger--alpha--ordered (retention_days)",
		"delete subscription to-ledger--beta--ordered",
	)
	awstest.Apply(t, module, b)
	expect()

	// Changes made behind busker's back. How far the worker scales isn't busker's to change.
	live, err := f.service(ctx)
	if err != nil {
		t.Fatal(err)
	}
	live.Template.MaxInstanceRequestConcurrency, live.Template.Revision = 10, ""
	live.Template.Scaling = &run.GoogleCloudRunV2RevisionScaling{MaxInstanceCount: 7}
	op, err := f.run.Projects.Locations.Services.Patch(live.Name, live).Context(ctx).Do()
	if err != nil {
		t.Fatal(err)
	}
	sub := f.subscriptionPath(subscriptionName(f.Deployment, b.Routes[0], "alpha"))
	_, patched := f.pubsub.Projects.Subscriptions.Patch(sub, &pubsub.UpdateSubscriptionRequest{Subscription: &pubsub.Subscription{Name: sub, AckDeadlineSeconds: 60}, UpdateMask: "ackDeadlineSeconds"}).Context(ctx).Do()
	repository := repositoryHandler{f.session}.path()
	_, cleaned := f.repositories.Patch(repository, &artifactregistry.Repository{NullFields: []string{"CleanupPolicies"}}).UpdateMask("cleanupPolicies").Context(ctx).Do()
	dead := f.subscriptionPath(deadLetterName(f.Deployment, "to-hook"))
	_, deleted := f.pubsub.Projects.Subscriptions.Delete(dead).Context(ctx).Do()
	if err := errors.Join(serviceHandler{f.session}.wait(ctx, op), patched, cleaned, deleted,
		f.setPolicy(ctx, topicsURL+f.topicPath(topicName(f.Deployment, "alpha")), gcpkit.Grant(publisherRole, f.beta))); err != nil {
		t.Fatal(err)
	}
	expect(
		"update topic alpha (publisher)",
		"update dead-letter to-hook--dead (drift)",
		"update repository worker (drift)",
		"update service worker (drift)",
		"update subscription to-hook--alpha--unordered (drift)",
	)
	awstest.Apply(t, module, b)
	expect()

	if live, err = f.service(ctx); err != nil {
		t.Fatal(err)
	}
	if got := live.Template.Scaling; got == nil || got.MaxInstanceCount != 7 {
		t.Errorf("the worker's scaling is now %+v", got)
	}

	// Another secret, ordering turned off, a subscription removed and one turned on.
	b.Routes[1].Ordered = false
	b.Routes[2].Enabled, b.Routes[2].Destination.Endpoint.Secret = true, two
	b.Routes = b.Routes[1:]
	access := func(ref string) string {
		return "secret-access " + gcpkit.SecretPath(f.Project, strings.TrimPrefix(ref, gcpkit.SecretStore))
	}
	expect(
		"delete dead-letter to-hook--dead",
		"create "+access(two), "delete "+access(one),
		"update service worker (routes)",
		"create subscription to-ledger--alpha--unordered", "delete subscription to-ledger--alpha--ordered",
		"create subscription paused--alpha--unordered", "delete subscription to-hook--alpha--unordered",
	)
	awstest.Apply(t, module, b)
	expect()
}
