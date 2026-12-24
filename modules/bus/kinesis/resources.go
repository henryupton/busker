package kinesis

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awskit"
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
	logGroupSpec struct {
		Labels map[string]string `json:"labels"`
		Drift  string            `json:"drift"`
	}
	workerRoleSpec struct {
		Key   string `json:"key"` // only if it isn't AWS's own
		Drift string `json:"drift"`
	}
	workerAccessSpec struct {
		Queues  []string `json:"queues"`
		Secrets []string `json:"secrets"`
	}
	functionSpec struct {
		Worker string                  `json:"worker"`
		With   json.RawMessage         `json:"with"`
		Routes map[string]busker.Route `json:"routes"`
		Labels map[string]string       `json:"labels"`
		Drift  string                  `json:"drift"`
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

func deadLetterName(deployment, route string) string {
	return busker.Name(deployment, 75, route, "dead")
}

func functionName(deployment string) string { return busker.Name(deployment, 64, "worker") }

func logGroupName(deployment string) string { return "/aws/lambda/" + functionName(deployment) }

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
		queue := kit.Resource("queue", deadLetterName(dep, r.Name), awskit.QueueSpec{Labels: r.Labels})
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
	return slices.Concat(streams, queues, workerResources(b, c), consumers, mappings), nil
}

// workerResources is empty if nothing needs delivering.
func workerResources(b busker.Broker, c Config) []busker.Resource {
	dep, settings := b.Bus.Name, worker.Settings(b)
	if len(settings.Routes) == 0 {
		return nil
	}
	name := functionName(dep)
	out := []busker.Resource{
		kit.Resource("log-group", logGroupName(dep), logGroupSpec{Labels: b.Bus.Labels}),
		kit.Resource("worker-role", name, workerRoleSpec{Key: c.KMSKeyARN}),
	}
	var access workerAccessSpec
	routes := map[string]busker.Route{}
	for _, r := range settings.Routes {
		routes[r.Name] = r
		end := r.Destination.Endpoint
		if end.Port == "aws-sqs" {
			access.Queues = append(access.Queues, end.Address)
		}
		if secret, ok := strings.CutPrefix(end.Secret, awskit.SecretStore); ok {
			access.Secrets = append(access.Secrets, secret)
		}
	}
	access.Queues, access.Secrets = distinct(access.Queues), distinct(access.Secrets)
	if len(access.Queues)+len(access.Secrets) > 0 {
		out = append(out, kit.Resource("worker-access", accessName(access), access))
	}
	return append(out, kit.Resource("function", name, functionSpec{Worker: b.Worker.Version, With: settings.Bus.With, Routes: routes, Labels: b.Bus.Labels}))
}

func distinct(items []string) []string { return slices.Compact(slices.Sorted(slices.Values(items))) }

// accessName changes with what's in it. That makes a change into a new policy and then the
// end of the old one, with the function updated in between, so deliveries that are still
// using the old settings keep their permissions.
func accessName(a workerAccessSpec) string {
	sum := sha256.Sum256([]byte(strings.Join(a.Queues, " ") + "\n" + strings.Join(a.Secrets, " ")))
	return "access-" + hex.EncodeToString(sum[:4])
}

// filter is what Lambda checks before it calls the worker. The source is in it because the
// stream proves who published an event, and the event itself could claim anything.
func filter(source string, types []string) string {
	data := map[string][]string{"source": {source}}
	if len(types) > 0 {
		data["type"] = types
	}
	raw, err := json.Marshal(map[string]any{"data": data})
	if err != nil {
		panic(err) // only strings, so it can't fail
	}
	return string(raw)
}
