package kinesis

import (
	"cmp"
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
	streamSpec struct {
		RetentionDays int               `json:"retention_days"`
		Publisher     string            `json:"publisher"` // a role, or "" if the source is turned off
		Key           string            `json:"key"`
		Labels        map[string]string `json:"labels"`
		Drift         string            `json:"drift"`
	}
	consumerSpec struct {
		Stream   string            `json:"stream"`
		Consumer string            `json:"consumer"`
		Labels   map[string]string `json:"labels"`
	}
	mappingSpec struct {
		Stream   string   `json:"stream"`
		Consumer string   `json:"consumer"`
		Source   string   `json:"source"`
		Types    []string `json:"types"`
		Drift    string   `json:"drift"`
	}
)

const awsKey = "alias/aws/kinesis"

func streamName(deployment, source string) string { return busker.Name(deployment, 128, source) }

// consumerName is how the worker knows which subscription a batch is for.
func consumerName(deployment, route string) string { return busker.Name(deployment, 128, route) }

// pairName names a subscription's reader of one stream.
func pairName(deployment, consumer, stream string) string {
	return consumer + "--" + strings.TrimPrefix(stream, busker.Prefix(deployment))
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
	dep := b.Bus.Name
	var streams, queues, consumers, mappings []busker.Resource
	for _, s := range b.Sources {
		spec := streamSpec{RetentionDays: b.Bus.RetentionDays, Key: cmp.Or(c.KMSKeyARN, awsKey), Labels: s.Labels}
		if s.Enabled {
			spec.Publisher = s.Principal.ID
		}
		stream := kit.Resource("stream", streamName(dep, s.Name), spec)
		stream.HoldsData = true
		streams = append(streams, stream)
	}
	for _, r := range b.Routes {
		queue := kit.Resource("queue", awskit.DeadLetterName(dep, r.Name), awskit.QueueSpec{Labels: r.Labels})
		queue.HoldsData = true
		queues = append(queues, queue)
		if !r.Enabled {
			continue
		}
		for _, source := range r.Sources {
			stream, consumer := streamName(dep, source), consumerName(dep, r.Name)
			name := pairName(dep, consumer, stream)
			consumers = append(consumers, kit.Resource("consumer", name, consumerSpec{Stream: stream, Consumer: consumer, Labels: r.Labels}))
			mappings = append(mappings, kit.Resource("mapping", name, mappingSpec{Stream: stream, Consumer: consumer, Source: source, Types: r.Types}))
		}
	}
	return slices.Concat(streams, queues, awsworker.Resources(b, reads(b, c)...), consumers, mappings), nil
}

// reads is what the worker's role needs to get events from the streams.
func reads(b busker.Broker, c Config) []awskit.Statement {
	s := awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Bus.Name}
	out := []awskit.Statement{{Sid: "Read", Effect: "Allow", Resource: s.ARN("kinesis", "stream/"+busker.Prefix(b.Bus.Name)+"*"), Action: []string{
		"kinesis:DescribeStream", "kinesis:DescribeStreamSummary", "kinesis:DescribeStreamConsumer",
		"kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:ListShards", "kinesis:SubscribeToShard",
	}}}
	if c.KMSKeyARN != "" {
		out = append(out, awskit.Statement{Sid: "Decrypt", Effect: "Allow", Action: "kms:Decrypt", Resource: c.KMSKeyARN})
	}
	return out
}

// filter works on the events in a Kinesis batch.
const filter awsworker.Filter = "data"
