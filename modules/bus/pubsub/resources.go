package pubsub

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// A spec is what busker compares for one kind of resource. resources builds what should
// exist, and each handler's List builds the same struct from what does.
//
// Drift names settings that busker always writes the same way and someone has since
// changed. It should be empty, so anything in it shows up in the plan and gets put back.
type (
	accountSpec struct {
		Drift string `json:"drift"`
	}
	topicSpec struct {
		RetentionDays int               `json:"retention_days"`
		Publisher     string            `json:"publisher"` // a service account, or "" if the source is turned off
		Labels        map[string]string `json:"labels"`
		Drift         string            `json:"drift"`
	}
	deadLetterSpec struct {
		Publisher string            `json:"publisher"` // the worker, or "" if there isn't one
		Labels    map[string]string `json:"labels"`
		Drift     string            `json:"drift"`
	}
	repositorySpec struct {
		Labels map[string]string `json:"labels"`
		Drift  string            `json:"drift"`
	}
	serviceSpec struct {
		Worker string                  `json:"worker"`
		With   json.RawMessage         `json:"with"`
		Routes map[string]busker.Route `json:"routes"`
		Labels map[string]string       `json:"labels"`
		Drift  string                  `json:"drift"`
	}
	subscriptionSpec struct {
		Topic         string            `json:"topic"`
		RetentionDays int               `json:"retention_days"`
		Labels        map[string]string `json:"labels"`
		Drift         string            `json:"drift"`
	}
)

func topicName(deployment, source string) string { return busker.Name(deployment, 255, source) }

func deadLetterName(deployment, route string) string {
	return busker.Name(deployment, 255, route, "dead")
}

// How a subscription delivers is the last part of its name. Pub/Sub can't turn ordering on or
// off, so changing it means a new subscription, which needs a new name.
const (
	inOrder  = "ordered"
	anyOrder = "unordered"
)

// subscriptionName is how the worker knows which route an event is for.
func subscriptionName(deployment string, r busker.Route, source string) string {
	order := anyOrder
	if r.Ordered {
		order = inOrder
	}
	return busker.Name(deployment, 255, r.Name, source, order)
}

// parts splits what follows the deployment in a name. A source's topic has one part, a
// dead-letter queue has two, and a subscription has three. ok is false for other names.
func parts(deployment, name string) (out []string, ok bool) {
	rest, ok := strings.CutPrefix(name, busker.Prefix(deployment))
	return strings.Split(rest, "--"), ok
}

func accountID(deployment string) string      { return busker.Name(deployment, 30, "worker") }
func serviceName(deployment string) string    { return busker.Name(deployment, 49, "worker") }
func repositoryName(deployment string) string { return busker.Name(deployment, 63, "worker") }

func accountEmail(s gcpkit.Scope) string {
	return accountID(s.Deployment) + "@" + s.Project + ".iam.gserviceaccount.com"
}

// resources lists everything a deployment needs, in the order it must be created.
func resources(b busker.Broker) ([]busker.Resource, error) {
	if b.Teardown {
		return nil, nil
	}
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return nil, err
	}
	dep, settings := b.Bus.Name, settingsFor(b)
	var account, topics, dead, deployed, subscriptions []busker.Resource
	email := ""
	if len(settings.Routes) > 0 { // or there's nothing to deliver
		email = accountEmail(gcpkit.Scope{Project: c.Project, Deployment: dep})
		account = append(account, kit.Resource("service-account", accountID(dep), accountSpec{}))
		deployed = workerResources(b, c, settings)
	}
	for _, s := range b.Sources {
		spec := topicSpec{RetentionDays: b.Bus.RetentionDays, Labels: s.Labels}
		if s.Enabled {
			spec.Publisher = s.Principal.ID
		}
		topic := kit.Resource("topic", topicName(dep, s.Name), spec)
		topic.HoldsData = true
		topics = append(topics, topic)
	}
	for _, r := range b.Routes {
		letters := kit.Resource("dead-letter", deadLetterName(dep, r.Name), deadLetterSpec{Publisher: email, Labels: r.Labels})
		letters.HoldsData = true
		dead = append(dead, letters)
		if !r.Enabled {
			continue
		}
		for _, source := range r.Sources {
			subscription := kit.Resource("subscription", subscriptionName(dep, r, source), subscriptionSpec{
				Topic: topicName(dep, source), RetentionDays: b.Bus.RetentionDays, Labels: r.Labels,
			})
			subscription.Fixed = []string{"topic"} // it only differs if someone has deleted the topic
			subscriptions = append(subscriptions, subscription)
		}
	}
	return slices.Concat(account, topics, dead, deployed, subscriptions), nil
}

// settingsFor adds the event types to what a worker usually needs. Pub/Sub can't change a
// subscription's filter, so the worker leaves out the types that a route doesn't want.
func settingsFor(b busker.Broker) busker.Broker {
	types := map[string][]string{}
	for _, r := range b.Routes {
		types[r.Name] = r.Types
	}
	out := worker.Settings(b)
	for i, r := range out.Routes {
		out.Routes[i].Types = types[r.Name]
	}
	return out
}

func workerResources(b busker.Broker, c Config, settings busker.Broker) []busker.Resource {
	dep := b.Bus.Name
	out := []busker.Resource{kit.Resource("repository", repositoryName(dep), repositorySpec{Labels: b.Bus.Labels})}
	for _, secret := range secretsOf(settings.Routes, c.Project) {
		out = append(out, kit.Resource("secret-access", secret, struct{}{}))
	}
	routes := map[string]busker.Route{}
	for _, r := range settings.Routes {
		routes[r.Name] = r
	}
	return append(out, kit.Resource("service", serviceName(dep), serviceSpec{Worker: b.Worker.Version, With: settings.Bus.With, Routes: routes, Labels: b.Bus.Labels}))
}

// secretsOf lists the Google secrets that routes need, by path.
func secretsOf(routes []busker.Route, project string) []string {
	var out []string
	for _, r := range routes {
		if name, ok := strings.CutPrefix(r.Destination.Endpoint.Secret, gcpkit.SecretStore); ok && r.Enabled {
			out = append(out, gcpkit.SecretPath(project, name))
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(out)))
}
