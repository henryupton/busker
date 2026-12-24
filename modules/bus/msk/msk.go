// Package msk brokers events with a Kafka cluster on Amazon MSK. Each source has a topic,
// each subscription reads the topics it names, and one Lambda function runs busker worker to
// deliver for them all. The cluster is yours, and busker only adds topics to it.
package msk

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

func init() { busker.RegisterBus("msk", Bus{}) }

// Bus is the module. Tests replace connect; nil means the usual AWS credentials.
type Bus struct {
	connect func(context.Context, busker.Broker) (*session, error)
}

// Config names the account so that check works offline and plan can refuse the wrong credentials.
type Config struct {
	Region     string `json:"region" jsonschema_description:"The AWS Region the cluster is in."`
	AccountID  string `json:"account_id" jsonschema_description:"The AWS account the cluster is in. busker stops if your credentials belong to another one."`
	ClusterARN string `json:"cluster_arn" jsonschema_description:"The MSK cluster to use. It has to be a provisioned one, with IAM access control turned on."`
	Partitions int    `json:"partitions,omitempty" jsonschema_description:"How many partitions each topic has. Defaults to 6. It can go up later, but not down."`
}

const defaultPartitions = 6

func (c Config) partitions() int { return cmp.Or(c.Partitions, defaultPartitions) }

var clusterPattern = regexp.MustCompile(`^arn:aws[a-z-]*:kafka:[a-z0-9-]+:[0-9]{12}:cluster/[A-Za-z0-9-]+/[a-f0-9-]+$`)

func (c Config) Validate() error {
	if err := awskit.ValidateAccount(c.Region, c.AccountID); err != nil {
		return err
	}
	switch {
	case c.ClusterARN == "":
		return errors.New("cluster_arn is required")
	case !clusterPattern.MatchString(c.ClusterARN):
		return fmt.Errorf("cluster_arn %q isn't an MSK cluster's ARN", c.ClusterARN)
	case awskit.ARNField(c.ClusterARN, 3) != c.Region || awskit.ARNField(c.ClusterARN, 4) != c.AccountID:
		return errors.New("cluster_arn is in a different account or Region from the ones in bus.yml")
	case c.Partitions < 0:
		return errors.New("partitions must be at least 1")
	}
	return nil
}

// within returns the ARN of a topic or a consumer group in the cluster.
func (c Config) within(kind, name string) string {
	return strings.Replace(c.ClusterARN, ":cluster/", ":"+kind+"/", 1) + "/" + name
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
		if err := errors.Join(s.checkCluster(ctx), s.worker.CheckSecrets(ctx, b.Routes)); err != nil {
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
	plan := reconcile.Diff(desired, live)
	return plan, checkPartitions(plan)
}

// checkPartitions stops a plan that Kafka would refuse halfway through.
func checkPartitions(p busker.Plan) error {
	for _, c := range p.Changes {
		if c.Action != busker.Update || c.Desired.Kind != "topic" {
			continue
		}
		was, err := kit.SpecOf[topicSpec](*c.Live)
		if err != nil {
			return err
		}
		want, err := kit.SpecOf[topicSpec](*c.Desired)
		if err != nil {
			return err
		}
		if want.Partitions < was.Partitions {
			return fmt.Errorf("topic %s has %d partitions, and Kafka can't take any away. Set partitions to %d or more", c.Live.Name, was.Partitions, was.Partitions)
		}
	}
	return nil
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

// Report gives the two things a publisher needs: the brokers' addresses and its topic.
func (m Bus) Report(ctx context.Context, b busker.Broker) (string, error) {
	s, err := m.session(ctx, b)
	if err != nil {
		return "", err
	}
	brokers, err := brokersOf(ctx, s.kafka, s.config.ClusterARN)
	if err != nil {
		return "", err
	}
	return report(b, brokers), nil
}

func report(b busker.Broker, brokers string) string {
	var out strings.Builder
	out.WriteString("Publish to these topics:\n\n")
	for _, s := range b.Sources {
		if s.Enabled {
			fmt.Fprintf(&out, "%s: %s\n", s.Name, topicName(b.Bus.Name, s.Name))
		}
	}
	fmt.Fprintf(&out, "\nThe brokers are:\n\n%s\n", brokers)
	return out.String()
}
