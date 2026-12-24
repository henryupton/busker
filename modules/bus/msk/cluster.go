package msk

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
	"github.com/aws/aws-sdk-go-v2/service/kafka/types"
)

func (s *session) cluster(ctx context.Context) (types.Cluster, error) {
	out, err := s.kafka.DescribeClusterV2(ctx, &kafka.DescribeClusterV2Input{ClusterArn: &s.config.ClusterARN})
	if err != nil {
		return types.Cluster{}, fmt.Errorf("read the cluster: %w", err)
	}
	return *out.ClusterInfo, nil
}

func (s *session) checkCluster(ctx context.Context) error {
	c, err := s.cluster(ctx)
	if err != nil {
		return err
	}
	return suits(c)
}

// suits says why busker can't use a cluster. One that lets anyone connect would let anyone
// publish as any source, whatever their role allows.
func suits(c types.Cluster) error {
	p := c.Provisioned
	if c.ClusterType != types.ClusterTypeProvisioned || p == nil {
		return errors.New("the cluster is MSK Serverless, and busker needs a provisioned one")
	}
	var major, minor int
	if p.CurrentBrokerSoftwareInfo != nil {
		_, _ = fmt.Sscanf(aws.ToString(p.CurrentBrokerSoftwareInfo.KafkaVersion), "%d.%d", &major, &minor) // zero if it's something new
	}
	if major == 2 || major == 3 && minor < 6 {
		return fmt.Errorf("the cluster runs Kafka %d.%d, and busker needs 3.6 or later", major, minor)
	}
	auth := p.ClientAuthentication
	if auth == nil || auth.Sasl == nil || auth.Sasl.Iam == nil || !aws.ToBool(auth.Sasl.Iam.Enabled) {
		return errors.New("the cluster needs IAM access control turned on")
	}
	if auth.Unauthenticated != nil && aws.ToBool(auth.Unauthenticated.Enabled) {
		return errors.New("the cluster allows unauthenticated access, so anyone who can reach it could publish as any source. Turn that off")
	}
	if c.State != types.ClusterStateActive {
		return fmt.Errorf("the cluster is %s, and busker needs it to be ACTIVE", c.State)
	}
	return nil
}

// copies is how many brokers keep each event. Three is usual, and what Express brokers insist on.
func copies(c types.Cluster) int32 {
	return min(aws.ToInt32(c.Provisioned.NumberOfBrokerNodes), 3)
}

// brokersOf returns the addresses to connect to with IAM, separated by commas.
func brokersOf(ctx context.Context, client *kafka.Client, clusterARN string) (string, error) {
	out, err := client.GetBootstrapBrokers(ctx, &kafka.GetBootstrapBrokersInput{ClusterArn: &clusterARN})
	if err != nil {
		return "", fmt.Errorf("find the brokers: %w", err)
	}
	return aws.ToString(out.BootstrapBrokerStringSaslIam), nil
}
