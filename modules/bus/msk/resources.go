package msk

import (
	"maps"
	"slices"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awsworker"
	"github.com/henryupton/busker/modules/internal/kit"
)

// A spec is what busker compares for one kind of resource. resources builds what should
// exist, and each handler's List builds the same struct from what does.
//
// Drift names settings that busker always writes the same way and someone has since
// changed. It should be empty, so anything in it shows up in the plan and gets put back.
type (
	topicSpec struct {
		RetentionDays int    `json:"retention_days"`
		Partitions    int    `json:"partitions"`
		Drift         string `json:"drift"`
	}
	aliasSpec struct {
		Drift string `json:"drift"`
	}
	mappingSpec struct {
		Topic   string   `json:"topic"`
		Alias   string   `json:"alias"`
		Source  string   `json:"source"`
		Types   []string `json:"types"`
		Pollers int      `json:"pollers"` // at most
		Drift   string   `json:"drift"`
	}
)

func topicName(deployment, source string) string { return busker.Name(deployment, 249, source) }

func topicNames(deployment string, sources []string) []string {
	var out []string
	for _, s := range sources {
		out = append(out, topicName(deployment, s))
	}
	return out
}

// failuresName is the topic for batches that keep crashing the worker. Lambda can only reach
// SQS if the cluster's network has a way out, and without one it would stop reading.
func failuresName(deployment string) string { return busker.Name(deployment, 249, "worker", "dead") }

const failureDays = 14 // the same as a dead-letter queue

// aliasName is how the worker knows which subscription a batch is for. Lambda says which
// alias it called, and nothing in a Kafka batch does.
func aliasName(deployment, route string) string { return busker.Name(deployment, 128, route) }

// pairName names a subscription's reader of one topic.
func pairName(deployment, alias, topic string) string {
	return alias + "--" + strings.TrimPrefix(topic, busker.Prefix(deployment))
}

// maxPollers keeps a full set of mappings inside the 2,000 pollers that AWS lets them share.
const maxPollers = 20

// resources lists everything a deployment needs, in the order it must be created.
func resources(b busker.Broker) ([]busker.Resource, error) {
	if b.Teardown {
		return nil, nil
	}
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return nil, err
	}
	dep := b.Bus.Name
	var topics, policies, queues, aliases, mappings []busker.Resource
	for _, s := range b.Sources {
		topic := kit.Resource("topic", topicName(dep, s.Name), topicSpec{RetentionDays: b.Bus.RetentionDays, Partitions: c.partitions()})
		topic.HoldsData = true
		topics = append(topics, topic)
	}
	if len(b.Routes) > 0 {
		failures := kit.Resource("topic", failuresName(dep), topicSpec{RetentionDays: failureDays, Partitions: 1})
		failures.HoldsData = true
		topics = append(topics, failures)
	}
	local, _ := awskit.Publishers(b.Sources, c.AccountID)
	for _, role := range slices.Sorted(maps.Keys(local)) {
		policies = append(policies, kit.Resource("publish-policy", awskit.PublishPolicyName(dep, role), awskit.PublishPolicySpec{
			Role: role, Bus: c.ClusterARN, Sources: topicNames(dep, local[role]),
		}))
	}
	for _, r := range b.Routes {
		queue := kit.Resource("queue", awskit.DeadLetterName(dep, r.Name), awskit.QueueSpec{Labels: r.Labels})
		queue.HoldsData = true
		queues = append(queues, queue)
		if !r.Enabled {
			continue
		}
		alias := aliasName(dep, r.Name)
		aliases = append(aliases, kit.Resource("alias", alias, aliasSpec{}))
		for _, source := range r.Sources {
			topic := topicName(dep, source)
			mappings = append(mappings, kit.Resource("mapping", pairName(dep, alias, topic), mappingSpec{
				Topic: topic, Alias: alias, Source: source, Types: r.Types, Pollers: min(c.partitions(), maxPollers),
			}))
		}
	}
	return slices.Concat(topics, policies, queues, awsworker.Resources(b, reads(dep, c)...), aliases, mappings), nil
}

// reads is what Lambda needs to get events from the cluster, using the worker's role. That
// includes putting a network interface next to the brokers.
func reads(deployment string, c Config) []awskit.Statement {
	allow := func(sid, resource string, actions ...string) awskit.Statement {
		return awskit.Statement{Sid: sid, Effect: "Allow", Action: actions, Resource: resource}
	}
	ours := busker.Prefix(deployment) + "*"
	return []awskit.Statement{
		allow("Connect", c.ClusterARN, "kafka-cluster:Connect", "kafka:DescribeClusterV2"),
		allow("Read", c.within("topic", ours), "kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"),
		allow("KeepPlace", c.within("group", ours), "kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"),
		allow("GiveUp", c.within("topic", failuresName(deployment)), "kafka-cluster:WriteData"),
		// AWS doesn't let these be limited to one cluster or network.
		allow("Reach", "*", "kafka:GetBootstrapBrokers", "ec2:CreateNetworkInterface", "ec2:DeleteNetworkInterface",
			"ec2:DescribeNetworkInterfaces", "ec2:DescribeSecurityGroups", "ec2:DescribeSubnets", "ec2:DescribeVpcs"),
	}
}

// publishDocument lets a role publish to its own topics. Kafka clients that never send an
// event twice need the second action.
func publishDocument(clusterARN string, topics []string) string {
	c := Config{ClusterARN: clusterARN}
	arns := make([]string, len(topics))
	for i, t := range topics {
		arns[i] = c.within("topic", t)
	}
	return awskit.Document(
		awskit.Statement{Sid: "Connect", Effect: "Allow", Action: []string{"kafka-cluster:Connect", "kafka-cluster:WriteDataIdempotently"}, Resource: clusterARN},
		awskit.Statement{Sid: "Publish", Effect: "Allow", Action: []string{"kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"}, Resource: arns},
	)
}

// readPublishDocument undoes publishDocument.
func readPublishDocument(doc []awskit.Statement) (clusterARN string, topics []string) {
	if len(doc) != 2 {
		return "", nil
	}
	clusterARN, _ = doc[0].Resource.(string)
	list, _ := doc[1].Resource.([]any)
	for _, item := range list {
		arn, _ := item.(string)
		topics = append(topics, awskit.LastPart(arn))
	}
	return clusterARN, topics
}

// filter works on the events in a Kafka batch.
const filter awsworker.Filter = "value"
