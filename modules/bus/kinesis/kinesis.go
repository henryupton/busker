// Package kinesis brokers events with Amazon Kinesis Data Streams. Each source has a stream,
// each subscription reads the streams it names, and one Lambda function runs busker worker to
// deliver for them all.
package kinesis

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/reconcile"
)

func init() { busker.RegisterBus("kinesis", Bus{}) }

// Bus is the module. Tests replace connect; nil means the usual AWS credentials.
type Bus struct {
	connect func(context.Context, busker.Broker) (*session, error)
}

// Config names the account so that check works offline and plan can refuse the wrong credentials.
type Config struct {
	Region    string `json:"region" jsonschema_description:"The AWS Region to create the streams in."`
	AccountID string `json:"account_id" jsonschema_description:"The AWS account to create the streams in. busker stops if your credentials belong to another one."`
	KMSKeyARN string `json:"kms_key_arn,omitempty" jsonschema_description:"A KMS key to encrypt the streams with. Defaults to AWS's own key for Kinesis, which publishers in other accounts can't use."`
}

var keyPattern = regexp.MustCompile(`^arn:aws[a-z-]*:kms:[a-z0-9-]+:[0-9]{12}:key/[A-Za-z0-9-]+$`)

func (c Config) Validate() error {
	if err := awskit.ValidateAccount(c.Region, c.AccountID); err != nil {
		return err
	}
	switch {
	case c.KMSKeyARN == "":
		return nil
	case !keyPattern.MatchString(c.KMSKeyARN):
		return fmt.Errorf("kms_key_arn %q isn't a KMS key's ARN", c.KMSKeyARN)
	case awskit.ARNField(c.KMSKeyARN, 3) != c.Region:
		return errors.New("kms_key_arn must be in the same Region as the streams")
	}
	return nil
}

func (Bus) Describe() busker.Description {
	return busker.Description{
		Config:       Config{},
		Capabilities: []string{"ordering"},
		Principals:   []string{"aws-iam"},
		Ports:        busker.SenderPorts(),
	}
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
		if err := s.worker.CheckSecrets(ctx, b.Routes); err != nil {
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

// Report gives each stream's ARN, and what publishers in other accounts still need.
func (Bus) Report(_ context.Context, b busker.Broker) (string, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return "", fmt.Errorf("with: %w", err)
	}
	return report(awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Bus.Name}, b.Sources, c.KMSKeyARN), nil
}

func report(s awskit.Scope, sources []busker.Source, key string) string {
	var out, elsewhere strings.Builder
	out.WriteString("Publish to these streams:\n\n")
	for _, src := range sources {
		if !src.Enabled {
			continue
		}
		stream := s.ARN("kinesis", "stream/"+streamName(s.Deployment, src.Name))
		fmt.Fprintf(&out, "%s: %s\n", src.Name, stream)
		if awskit.ARNField(src.Principal.ID, 4) != s.Account {
			fmt.Fprintf(&elsewhere, "\n%s\n%s\n", src.Principal.ID, awskit.Document(
				awskit.Statement{Effect: "Allow", Action: publishActions, Resource: stream},
				awskit.Statement{Effect: "Allow", Action: "kms:GenerateDataKey", Resource: key},
			))
		}
	}
	if elsewhere.Len() > 0 {
		out.WriteString("\nThese roles are in other AWS accounts, so they each need a policy there too:\n" + elsewhere.String())
	}
	return out.String()
}
