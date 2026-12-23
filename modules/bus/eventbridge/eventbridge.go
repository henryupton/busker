// Package eventbridge brokers events with an Amazon EventBridge Custom Event Bus.
package eventbridge

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/reconcile"
)

func init() { busker.RegisterBus("eventbridge", Bus{}) }

// Bus is the module. Tests replace connect; nil means the usual AWS credentials.
type Bus struct {
	connect func(context.Context, busker.Bus) (*session, error)
}

// Config names the account so that check works offline and plan can refuse the wrong credentials.
type Config struct {
	Region    string `json:"region" jsonschema_description:"The AWS Region to create the bus in."`
	AccountID string `json:"account_id" jsonschema_description:"The AWS account to create the bus in. busker stops if your credentials belong to another one."`
}

func (c Config) Validate() error { return awskit.ValidateAccount(c.Region, c.AccountID) }

func (Bus) Describe() busker.Description {
	return busker.Description{
		Config:       Config{},
		Capabilities: []string{"ordering", "rate-limit"},
		Principals:   []string{"aws-iam"},
		Ports:        []string{"http", "aws-sqs"},
	}
}

func (m Bus) session(ctx context.Context, b busker.Bus) (*session, error) {
	if m.connect != nil {
		return m.connect(ctx, b)
	}
	return open(ctx, b)
}

func (m Bus) Plan(ctx context.Context, b busker.Broker) (busker.Plan, error) {
	s, err := m.session(ctx, b.Bus)
	if err != nil {
		return busker.Plan{}, err
	}
	desired, err := resources(b, s.Account)
	if err != nil {
		return busker.Plan{}, err
	}
	if err := s.withSecretVersions(ctx, desired); err != nil {
		return busker.Plan{}, err
	}
	live, err := reconcile.Live(ctx, s.kinds(), b.Bus.Name)
	if err != nil {
		return busker.Plan{}, err
	}
	return reconcile.Diff(desired, live), nil
}

func (m Bus) Apply(ctx context.Context, b busker.Broker, p busker.Plan) error {
	s, err := m.session(ctx, b.Bus)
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

// Report gives the bus's address and what publishers in other accounts still need.
func (m Bus) Report(ctx context.Context, b busker.Broker) (string, error) {
	s, err := m.session(ctx, b.Bus)
	if err != nil {
		return "", err
	}
	name := busker.Name(b.Bus.Name, 256, "bus")
	arn, err := s.busARN(ctx, name)
	if err != nil {
		return "", err
	}
	if arn == "" {
		return "", fmt.Errorf("bus %q doesn't exist", name)
	}
	_, remote := awskit.Publishers(b.Sources, s.Account)
	return report(arn, remote), nil
}

func report(busARN string, remote map[string][]string) string {
	var out strings.Builder
	fmt.Fprintf(&out, "Publish to %s\n", busARN)
	if len(remote) > 0 {
		out.WriteString("\nThese roles are in other AWS accounts, so they each need a policy there too:\n")
	}
	for _, role := range slices.Sorted(maps.Keys(remote)) {
		doc := awskit.Document(awskit.Statement{Effect: "Allow", Action: "events:PutRawEvents", Resource: busARN, Condition: onlySources(remote[role])})
		fmt.Fprintf(&out, "\n%s\n%s\n", role, doc)
	}
	return out.String()
}
