package msk

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
	"github.com/aws/aws-sdk-go-v2/service/kafka/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// topicHandler manages topics through AWS's own API, which works from anywhere. Kafka's needs
// a way into the cluster's network. AWS's can be a minute behind.
type topicHandler struct{ *session }

const day = 24 * time.Hour

// topicSettings are the same on each topic, whatever the cluster's defaults. Compaction would
// throw away all but a subject's last event. The brokers' clock decides when an event
// arrived, so a publisher whose clock is wrong can't hide one from a new subscription.
var topicSettings = map[string]string{"cleanup.policy": "delete", "message.timestamp.type": "LogAppendTime"}

const (
	retentionKey = "retention.ms"
	sizeKey      = "max.message.bytes"
	// maxFailure has to hold a whole batch, which can be 6 MB before Lambda describes it.
	// If a batch doesn't fit, Lambda starts its retries again.
	maxFailure = 8 << 20
)

// settingsFor leaves out how long the topic keeps events.
func settingsFor(deployment, topic string) map[string]string {
	all := maps.Clone(topicSettings)
	if topic == failuresName(deployment) {
		all[sizeKey] = strconv.Itoa(maxFailure)
	}
	return all
}

func encodeSettings(deployment, topic string, retentionDays int) *string {
	all := settingsFor(deployment, topic)
	all[retentionKey] = strconv.FormatInt((time.Duration(retentionDays) * day).Milliseconds(), 10)
	return encode(all)
}

// encode writes base64 JSON. AWS's guide shows key=value lines, and its API refuses them.
func encode(settings map[string]string) *string {
	raw, _ := json.Marshal(settings) // a map of strings always works
	return aws.String(base64.StdEncoding.EncodeToString(raw))
}

func decodeSettings(encoded *string) (map[string]string, error) {
	raw, err := base64.StdEncoding.DecodeString(aws.ToString(encoded))
	if err != nil {
		return nil, fmt.Errorf("read the topic's settings: %w", err)
	}
	out := map[string]string{}
	if len(raw) == 0 {
		return out, nil // a topic that's still being made may not have them yet
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("read the topic's settings: %w", err)
	}
	return out, nil
}

// List goes by name alone, because topics can't be tagged.
func (h topicHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	var found []types.TopicInfo
	pages := kafka.NewListTopicsPaginator(h.kafka, &kafka.ListTopicsInput{ClusterArn: &h.config.ClusterARN, TopicNameFilter: aws.String(busker.Prefix(deployment))})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, gone(err)
		}
		for _, t := range page.Topics {
			if strings.HasPrefix(*t.TopicName, busker.Prefix(deployment)) {
				found = append(found, t)
			}
		}
	}
	return kit.Each(ctx, found, func(ctx context.Context, t types.TopicInfo) (*busker.Resource, error) {
		out, err := h.kafka.DescribeTopic(ctx, &kafka.DescribeTopicInput{ClusterArn: &h.config.ClusterARN, TopicName: t.TopicName})
		if err != nil {
			return nil, gone(err)
		}
		if out.Status == types.TopicStateDeleting {
			return nil, nil
		}
		return describeTopic(deployment, *t.TopicName, out)
	})
}

func describeTopic(deployment, name string, t *kafka.DescribeTopicOutput) (*busker.Resource, error) {
	settings, err := decodeSettings(t.Configs)
	if err != nil {
		return nil, err
	}
	kept, _ := strconv.ParseInt(settings[retentionKey], 10, 64)
	checks := map[string]bool{retentionKey: kept%day.Milliseconds() == 0}
	for k, v := range settingsFor(deployment, name) {
		checks[k] = settings[k] == v
	}
	r := kit.Resource("topic", name, topicSpec{RetentionDays: int(kept / day.Milliseconds()), Partitions: int(aws.ToInt32(t.PartitionCount)), Drift: kit.Drift(checks)})
	r.HoldsData = true
	return &r, nil
}

func (h topicHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[topicSpec](desired)
	if err != nil {
		return err
	}
	cluster, err := h.cluster(ctx)
	if err != nil {
		return err
	}
	err = h.whenFree(ctx, func() error {
		_, err := h.kafka.CreateTopic(ctx, &kafka.CreateTopicInput{
			ClusterArn: &h.config.ClusterARN, TopicName: &desired.Name, Configs: encodeSettings(h.Deployment, desired.Name, spec.RetentionDays),
			PartitionCount: aws.Int32(int32(spec.Partitions)), ReplicationFactor: aws.Int32(copies(cluster)),
		})
		return err
	})
	if !awskit.IsCode(err, "TopicExistsException") {
		return err
	}
	return h.adopt(ctx, desired)
}

// adopt is for a topic that List missed, which it can for a minute after an apply that failed
// partway.
func (h topicHandler) adopt(ctx context.Context, desired busker.Resource) error {
	var live *busker.Resource
	if err := kit.Until(ctx, 2*time.Minute, func() (bool, error) {
		out, err := h.kafka.DescribeTopic(ctx, &kafka.DescribeTopicInput{ClusterArn: &h.config.ClusterARN, TopicName: &desired.Name})
		if err != nil {
			return false, gone(err)
		}
		live, err = describeTopic(h.Deployment, desired.Name, out)
		return out.Status == types.TopicStateActive, err
	}); err != nil {
		return err
	}
	return h.Update(ctx, *live, desired)
}

// Update makes two calls, because AWS won't change settings and partitions in one.
func (h topicHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[topicSpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[topicSpec](desired)
	if err != nil {
		return err
	}
	if was.RetentionDays != want.RetentionDays || was.Drift != "" {
		if err := h.whenFree(ctx, func() error {
			_, err := h.kafka.UpdateTopic(ctx, &kafka.UpdateTopicInput{ClusterArn: &h.config.ClusterARN, TopicName: &desired.Name, Configs: encodeSettings(h.Deployment, desired.Name, want.RetentionDays)})
			return err
		}); err != nil {
			return err
		}
	}
	if was.Partitions == want.Partitions {
		return nil
	}
	return h.whenFree(ctx, func() error {
		_, err := h.kafka.UpdateTopic(ctx, &kafka.UpdateTopicInput{ClusterArn: &h.config.ClusterARN, TopicName: &desired.Name, PartitionCount: aws.Int32(int32(want.Partitions))})
		return err
	})
}

func (h topicHandler) Delete(ctx context.Context, live busker.Resource) error {
	return gone(h.whenFree(ctx, func() error {
		_, err := h.kafka.DeleteTopic(ctx, &kafka.DeleteTopicInput{ClusterArn: &h.config.ClusterARN, TopicName: &live.Name})
		return err
	}))
}

// whenFree retries while AWS is still making an earlier change.
func (h topicHandler) whenFree(ctx context.Context, do func() error) error {
	return kit.Retry(ctx, 2*time.Minute, busy, do)
}

// busy has to read the message, because a topic that's still changing is a bad request too.
func busy(err error) bool {
	return awskit.IsCode(err, "ConflictException", "TooManyRequestsException") ||
		awskit.IsCode(err, "BadRequestException") && strings.Contains(err.Error(), "ING state")
}

func gone(err error) error {
	if awskit.IsCode(err, "NotFoundException", "UnknownTopicOrPartitionException") {
		return nil
	}
	return err
}
