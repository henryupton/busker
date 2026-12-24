// Package pubsub brokers events with Google Cloud Pub/Sub. Each source has a topic, each
// subscription has a push subscription to the topics it names, and one Cloud Run service runs
// busker worker to deliver for them all.
package pubsub

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/reconcile"
)

func init() { busker.RegisterBus("pubsub", Bus{}) }

// Bus is the module. Tests replace connect; nil means the usual Google credentials.
type Bus struct {
	connect func(context.Context, busker.Broker) (*session, error)
}

type Config struct {
	Project string `json:"project" jsonschema_description:"The ID of the Google Cloud project to create the topics in."`
	Region  string `json:"region" jsonschema_description:"The region to keep events in, and to run the worker in."`
}

func (c Config) Validate() error { return gcpkit.ValidatePlace(c.Project, c.Region) }

func (Bus) Describe() busker.Description {
	return busker.Description{
		Config:       Config{},
		Capabilities: []string{"ordering"},
		Principals:   []string{"gcp-service-account"},
		Ports:        ports(),
	}
}

// ports leaves out SQS, because the worker has no AWS credentials.
func ports() []string {
	var out []string
	for _, p := range busker.SenderPorts() {
		if p != "aws-sqs" {
			out = append(out, p)
		}
	}
	return out
}

func (m Bus) session(ctx context.Context, b busker.Broker) (*session, error) {
	if m.connect != nil {
		return m.connect(ctx, b)
	}
	return open(ctx, b)
}

func (m Bus) Plan(ctx context.Context, b busker.Broker) (busker.Plan, error) {
	s, err := m.session(ctx, b)
	if err != nil {
		return busker.Plan{}, err
	}
	if !b.Teardown {
		if err := s.checkSecrets(ctx, b.Routes); err != nil {
			return busker.Plan{}, err
		}
	}
	desired, err := resources(b)
	if err != nil {
		return busker.Plan{}, err
	}
	live, err := reconcile.Live(ctx, s.kinds(), b.Bus.Name)
	if err != nil {
		return busker.Plan{}, err
	}
	return reconcile.Diff(desired, live), nil
}

func (m Bus) Apply(ctx context.Context, b busker.Broker, p busker.Plan) error {
	s, err := m.session(ctx, b)
	if err != nil {
		return err
	}
	err = reconcile.Apply(ctx, s.kinds(), p)
	done := p.Changes
	var partial *busker.ApplyError
	if errors.As(err, &partial) {
		done = partial.Done
	}
	return errors.Join(err, reconcile.Settle(ctx, s.kinds(), b.Bus.Name, done))
}

// Report gives each topic's name.
func (Bus) Report(_ context.Context, b busker.Broker) (string, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return "", fmt.Errorf("with: %w", err)
	}
	var out strings.Builder
	out.WriteString("Publish to these topics:\n\n")
	for _, s := range b.Sources {
		if s.Enabled {
			fmt.Fprintf(&out, "%s: projects/%s/topics/%s\n", s.Name, c.Project, topicName(b.Bus.Name, s.Name))
		}
	}
	return out.String(), nil
}
