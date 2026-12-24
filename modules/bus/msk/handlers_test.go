package msk

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
	kafkatypes "github.com/aws/aws-sdk-go-v2/service/kafka/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/smithy-go"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awsworker"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

func offline() *session {
	return &session{
		Scope:  awskit.Scope{Region: "ap-southeast-2", Account: "111111111111", Deployment: "prod"},
		config: Config{Region: "ap-southeast-2", AccountID: "111111111111", ClusterARN: testCluster},
	}
}

func ofKind[T any](t *testing.T, kind string) (found []busker.Resource, specs []T) {
	t.Helper()
	all, err := resources(example())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if r.Kind != kind {
			continue
		}
		spec, err := kit.SpecOf[T](r)
		if err != nil {
			t.Fatal(err)
		}
		found, specs = append(found, r), append(specs, spec)
	}
	return found, specs
}

func liveMapping(h mappingHandler, spec mappingSpec) types.EventSourceMappingConfiguration {
	return types.EventSourceMappingConfiguration{
		EventSourceArn: aws.String(testCluster), Topics: []string{spec.Topic}, State: aws.String("Enabled"),
		FunctionArn:    aws.String("arn:aws:lambda:ap-southeast-2:111111111111:function:busker-prod--worker:" + spec.Alias),
		FilterCriteria: filter.Criteria(spec.Source, spec.Types), FunctionResponseTypes: awsworker.ResponseTypes,
		BatchSize: aws.Int32(batchSize), MaximumBatchingWindowInSeconds: aws.Int32(0), ProvisionedPollerConfig: h.pollers(spec), DestinationConfig: h.onFailure(),
		MaximumRetryAttempts: aws.Int32(maxRetries), MaximumRecordAgeInSeconds: aws.Int32(-1), BisectBatchOnFunctionError: aws.Bool(false),
	}
}

// What busker writes has to read back the same, or every plan shows a change.
func TestMappingReadsBack(t *testing.T) {
	h := mappingHandler{offline()}
	mappings, specs := ofKind[mappingSpec](t, "mapping")
	if len(mappings) != 3 {
		t.Fatalf("got %d mappings", len(mappings))
	}
	for i, r := range mappings {
		if plan := reconcile.Diff([]busker.Resource{r}, []busker.Resource{h.describe(liveMapping(h, specs[i]))}); len(plan.Changes) > 0 {
			t.Errorf("%s: %+v", r.Name, plan.Changes[0])
		}
	}
	type live = types.EventSourceMappingConfiguration
	for want, change := range map[string]func(m *live){
		"cluster":  func(m *live) { m.EventSourceArn = aws.String(testCluster + "2") },
		"state":    func(m *live) { m.State = aws.String("Disabled") },
		"batching": func(m *live) { m.BatchSize = aws.Int32(10) },
		"retries":  func(m *live) { m.BisectBatchOnFunctionError = aws.Bool(true) },
		"failures": func(m *live) { m.DestinationConfig = nil },
		"response": func(m *live) { m.FunctionResponseTypes = nil },
		"filter":   func(m *live) { m.FilterCriteria = nil },
		"pollers":  func(m *live) { m.ProvisionedPollerConfig = nil },
	} {
		m := liveMapping(h, specs[0])
		change(&m)
		if got := h.describe(m).Spec["drift"]; got != want {
			t.Errorf("got drift %q, want %q", got, want)
		}
	}
}

func TestTopicReadsBack(t *testing.T) {
	topics, specs := ofKind[topicSpec](t, "topic")
	for i, r := range topics {
		live, err := describeTopic("prod", r.Name, &kafka.DescribeTopicOutput{PartitionCount: aws.Int32(int32(specs[i].Partitions)), Configs: encodeSettings("prod", r.Name, specs[i].RetentionDays)})
		if err != nil {
			t.Fatal(err)
		}
		if plan := reconcile.Diff([]busker.Resource{r}, []busker.Resource{*live}); len(plan.Changes) > 0 {
			t.Errorf("%s: %+v", r.Name, plan.Changes[0])
		}
	}
	for settings, want := range map[string]string{
		`{"cleanup.policy": "compact", "message.timestamp.type": "LogAppendTime", "retention.ms": "604800000"}`:                 "cleanup.policy",
		`{"cleanup.policy": "delete", "retention.ms": "604800000"}`:                                                             "message.timestamp.type",
		`{"cleanup.policy": "delete", "message.timestamp.type": "LogAppendTime", "retention.ms": "604800001", "flush.ms": "1"}`: "retention.ms",
		``: "cleanup.policy, message.timestamp.type",
	} {
		live, err := describeTopic("prod", "t", &kafka.DescribeTopicOutput{PartitionCount: aws.Int32(6), Configs: aws.String(base64.StdEncoding.EncodeToString([]byte(settings)))})
		if err != nil || live.Spec["drift"] != want {
			t.Errorf("got %v, %v, want drift in %s", live, err, want)
		}
	}
}

func TestPublishPolicyReadsBack(t *testing.T) {
	_, specs := ofKind[awskit.PublishPolicySpec](t, "publish-policy")
	if len(specs) != 1 {
		t.Fatalf("got %d policies", len(specs))
	}
	cluster, topics := readPublishDocument(awskit.ReadDocument(publishDocument(specs[0].Bus, specs[0].Sources)))
	if cluster != testCluster || !reflect.DeepEqual(topics, []string{"busker-prod--billing", "busker-prod--refunds"}) {
		t.Errorf("got %s, %v", cluster, topics)
	}
}

func TestPartitionsOnlyGoUp(t *testing.T) {
	topic := func(partitions int) []busker.Resource {
		return []busker.Resource{kit.Resource("topic", "busker-prod--billing", topicSpec{Partitions: partitions})}
	}
	if err := checkPartitions(reconcile.Diff(topic(12), topic(6))); err != nil {
		t.Error(err)
	}
	err := checkPartitions(reconcile.Diff(topic(3), topic(6)))
	if err == nil || err.Error() != "topic busker-prod--billing has 6 partitions, and Kafka can't take any away. Set partitions to 6 or more" {
		t.Errorf("got %v", err)
	}
}

func TestSuits(t *testing.T) {
	on := aws.Bool(true)
	tests := []struct {
		name   string
		change func(c *kafkatypes.Cluster)
		want   string
	}{
		{"fine", func(*kafkatypes.Cluster) {}, ""},
		{"KRaft", func(c *kafkatypes.Cluster) {
			c.Provisioned.CurrentBrokerSoftwareInfo.KafkaVersion = aws.String("4.1.x.kraft")
		}, ""},
		{"a password sign-in as well", func(c *kafkatypes.Cluster) {
			c.Provisioned.ClientAuthentication.Sasl.Scram = &kafkatypes.Scram{Enabled: on}
		}, ""},
		{"serverless", func(c *kafkatypes.Cluster) { c.ClusterType, c.Provisioned = kafkatypes.ClusterTypeServerless, nil }, "is MSK Serverless"},
		{"too old", func(c *kafkatypes.Cluster) {
			c.Provisioned.CurrentBrokerSoftwareInfo.KafkaVersion = aws.String("3.5.1")
		}, "runs Kafka 3.5"},
		{"no IAM", func(c *kafkatypes.Cluster) { c.Provisioned.ClientAuthentication.Sasl = nil }, "needs IAM access control"},
		{"open to anyone", func(c *kafkatypes.Cluster) {
			c.Provisioned.ClientAuthentication.Unauthenticated = &kafkatypes.Unauthenticated{Enabled: on}
		}, "allows unauthenticated access"},
		{"still starting", func(c *kafkatypes.Cluster) { c.State = kafkatypes.ClusterStateCreating }, "is CREATING"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := kafkatypes.Cluster{ClusterType: kafkatypes.ClusterTypeProvisioned, State: kafkatypes.ClusterStateActive, Provisioned: &kafkatypes.Provisioned{
				CurrentBrokerSoftwareInfo: &kafkatypes.BrokerSoftwareInfo{KafkaVersion: aws.String("3.9.x")},
				ClientAuthentication:      &kafkatypes.ClientAuthentication{Sasl: &kafkatypes.Sasl{Iam: &kafkatypes.Iam{Enabled: on}}},
			}}
			tt.change(&c)
			if err := suits(c); tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func TestReport(t *testing.T) {
	want := "Publish to these topics:\n\nbilling: busker-prod--billing\nrefunds: busker-prod--refunds\n\nThe brokers are:\n\nb-1.example.com:9098,b-2.example.com:9098\n"
	if got := report(example(), "b-1.example.com:9098,b-2.example.com:9098"); got != want {
		t.Errorf("got %s", got)
	}
}

func TestBusy(t *testing.T) {
	for message, want := range map[string]bool{
		"You can't update a topic in UPDATING state.": true,
		"The provided configurations are invalid.":    false,
	} {
		if got := busy(&smithy.GenericAPIError{Code: "BadRequestException", Message: message}); got != want {
			t.Errorf("%s: got %v", message, got)
		}
	}
}
