//go:build live

package msk

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/conformance"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awslambda"
	"github.com/henryupton/busker/modules/internal/awstest"
	"github.com/henryupton/busker/modules/internal/awsworker"
	"github.com/henryupton/busker/modules/internal/kit"
)

// These tests create real resources and delete them again. Besides what awstest needs, they
// use a cluster that's already there:
//
//	BUSKER_TEST_CLUSTER  its ARN
//	BUSKER_TEST_BROKERS  how to reach each broker, such as b-1.example.com:9098=127.0.0.1:19001.
//	                     Leave out the part after = if the test can reach it directly
func setUp(t *testing.T) (*awstest.Fixture, Bus) {
	t.Helper()
	cluster := os.Getenv("BUSKER_TEST_CLUSTER")
	if cluster == "" {
		t.Fatal("BUSKER_TEST_CLUSTER isn't set")
	}
	f := awstest.New(t, "msk", map[string]string{"cluster_arn": cluster})
	return f, Bus{connect: func(ctx context.Context, b busker.Broker) (*session, error) {
		return newSession(ctx, b, f.Config, f.IAMConfig)
	}}
}

func expect(t *testing.T, module Bus, b busker.Broker, want ...string) {
	t.Helper()
	awstest.Expect(t, module, b, nil, want...)
}

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, newHarness(t))
}

// harness adds to awstest.Sink what's particular to MSK.
type harness struct {
	*awstest.Sink
	module     Bus
	worker     busker.Worker
	brokers    string
	tunnels    map[string]string // by broker
	publishers map[string]*Publisher
}

func newHarness(t *testing.T) *harness {
	f, module := setUp(t)
	h := &harness{Sink: awstest.NewSink(t, f), module: module, worker: awstest.Worker(t), tunnels: map[string]string{}, publishers: map[string]*Publisher{}}
	var brokers []string
	for item := range strings.SplitSeq(os.Getenv("BUSKER_TEST_BROKERS"), ",") {
		broker, tunnel, _ := strings.Cut(item, "=")
		brokers, h.tunnels[broker] = append(brokers, broker), tunnel
	}
	h.brokers = strings.Join(brokers, ",")
	t.Cleanup(func() {
		for _, p := range h.publishers {
			p.Close()
		}
		awstest.Destroy(t, module, h.Broker()) // in case the suite stopped early
	})
	return h
}

// dial goes through a tunnel if there is one, and still checks the broker's own certificate.
func (h *harness) dial(ctx context.Context, network, host string) (net.Conn, error) {
	name, _, err := net.SplitHostPort(host)
	if err != nil {
		return nil, err
	}
	to := host
	if tunnel := h.tunnels[host]; tunnel != "" {
		to = tunnel
	}
	d := tls.Dialer{Config: &tls.Config{ServerName: name}}
	return d.DialContext(ctx, network, to)
}

func (h *harness) Module() busker.BusModule { return h.module }

func (h *harness) Broker() busker.Broker {
	b := h.Sink.Broker()
	b.Worker = h.worker
	return b
}

// Timing allows for Lambda taking a few minutes to start reading.
func (h *harness) Timing() conformance.Timing {
	return conformance.Timing{Arrive: 6 * time.Minute, Quiet: 20 * time.Second, Poll: time.Second}
}

func (h *harness) as(source string) *Publisher {
	if h.publishers[source] == nil {
		h.publishers[source] = newPublisher(h.As(source), h.brokers, h.Deployment, h.dial)
	}
	return h.publishers[source]
}

// PublishAs gives a refusal straight away. A role that's just been allowed to publish is
// refused for a while, and the suite tries again.
func (h *harness) PublishAs(ctx context.Context, source string, e busker.Event) error {
	return h.as(source).Publish(ctx, e)
}

// Forge puts an event in another source's topic.
func (h *harness) Forge(ctx context.Context, source string, e busker.Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	client, err := h.as(source).open(ctx)
	if err != nil {
		return err
	}
	return client.ProduceSync(ctx, &kgo.Record{Topic: topicName(h.Deployment, source), Key: []byte(e.Subject), Value: data}).FirstErr()
}

func (h *harness) DeadLetters(ctx context.Context, route string) ([]conformance.DeadLetter, error) {
	bodies, err := h.Drain(ctx, awskit.DeadLetterName(h.Deployment, route))
	var out []conformance.DeadLetter
	for _, b := range bodies {
		var d awslambda.DeadLetter
		var e busker.Event
		if err := errors.Join(json.Unmarshal([]byte(b), &d), json.Unmarshal(d.Event, &e)); err != nil {
			return nil, err
		}
		out = append(out, conformance.DeadLetter{EventID: e.ID, Attempts: d.Attempts})
	}
	return out, err
}

func TestNotOurs(t *testing.T) {
	t.Parallel()
	f, module := setUp(t)
	f.ExpectNotOurs(t, module, f.Broker("https://example.com/events"))
}

func TestLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f, module := setUp(t)
	b := f.Broker("https://example.com/events")
	b.Worker = awstest.Worker(t)
	t.Cleanup(func() { awstest.Destroy(t, module, b) })

	s, err := module.connect(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := resources(b)
	if err != nil {
		t.Fatal(err)
	}
	topics := topicHandler{s}
	if err := topics.Create(ctx, desired[0]); err != nil {
		t.Fatal(err)
	}
	// As when an apply fails partway and is run again before AWS lists the topic.
	if err := topics.Create(ctx, desired[0]); err != nil {
		t.Errorf("creating a topic that exists: %v", err)
	}
	awstest.Apply(t, module, b)
	expect(t, module, b)

	// Everything that can change in place.
	var with map[string]any
	if err := json.Unmarshal(b.Bus.With, &with); err != nil {
		t.Fatal(err)
	}
	with["partitions"] = 8
	raw, err := json.Marshal(with)
	if err != nil {
		t.Fatal(err)
	}
	b.Bus.With, b.Bus.RetentionDays, b.Bus.Labels = raw, 2, map[string]string{"team": "platform"}
	b.Sources[1].Enabled = false
	b.Routes[0].Attempts, b.Routes[0].Types, b.Routes[0].Payload = 3, []string{"made", "sold"}, nil
	b.Routes[0].Labels = map[string]string{"owner": "crm"}
	b.Routes[1].Sources = []string{"alpha"}
	expect(t, module, b,
		"update topic alpha (partitions,retention_days)",
		"update topic beta (partitions,retention_days)",
		"delete publish-policy publish--"+f.Prefix+"-beta",
		"update queue to-hook--dead (labels)",
		"update log-group /aws/lambda/busker-"+f.Deployment+"--worker (labels)",
		"update function worker (labels,routes,with)",
		"update mapping to-hook--alpha (pollers,types)",
		"update mapping to-ledger--alpha (pollers)",
		"delete mapping to-ledger--beta",
	)
	awstest.Apply(t, module, b)
	expect(t, module, b)

	// Changes made behind busker's back.
	mappings, err := mappingHandler{s}.all(ctx)
	if err != nil {
		t.Fatal(err)
	}
	topic, alias := namesIn(mappings[0])
	name := awsworker.FunctionName(f.Deployment)
	alpha := topicName(f.Deployment, "alpha")
	settings, err := decodeSettings(encodeSettings(f.Deployment, alpha, 2))
	if err != nil {
		t.Fatal(err)
	}
	settings["cleanup.policy"] = "compact"
	policy := s.IAMARN("policy", awskit.PublishPolicyName(f.Deployment, f.Alpha))
	for _, err := range []error{
		second(s.worker.Lambda.UpdateEventSourceMapping(ctx, &lambda.UpdateEventSourceMappingInput{UUID: mappings[0].UUID, Enabled: aws.Bool(false)})),
		second(s.worker.Lambda.UpdateFunctionConfiguration(ctx, &lambda.UpdateFunctionConfigurationInput{FunctionName: &name, MemorySize: aws.Int32(256)})),
		second(s.kafka.UpdateTopic(ctx, &kafka.UpdateTopicInput{ClusterArn: &s.config.ClusterARN, TopicName: &alpha, Configs: encode(settings)})),
		second(s.iam.DetachRolePolicy(ctx, &iam.DetachRolePolicyInput{RoleName: aws.String(awskit.LastPart(f.Alpha)), PolicyArn: &policy})),
		f.WidenWorkerRole(ctx, name),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(90 * time.Second) // AWS's topic API is about a minute behind
	expect(t, module, b,
		"update topic alpha (drift)",
		"update publish-policy publish--"+f.Prefix+"-alpha (role)",
		"update worker-role worker (drift)",
		"update function worker (drift)",
		"update mapping "+strings.TrimPrefix(pairName(f.Deployment, alias, topic), busker.Prefix(f.Deployment))+" (drift)",
	)
	awstest.Apply(t, module, b)
	expect(t, module, b)

	// A new destination and ordering, a subscription removed and one turned on.
	b.Routes[1].Destination, b.Routes[1].Ordered = b.Routes[0].Destination, false
	b.Routes[2].Enabled = true
	b.Routes = b.Routes[1:]
	plan, err := module.Plan(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	var access []string // these two have a hash for a name
	for _, c := range plan.Changes {
		if c.Resource().Kind == "worker-access" {
			access = append(access, string(c.Action)+" worker-access "+c.Resource().Name)
		}
	}
	if len(access) != 2 {
		t.Errorf("want a new access policy and the end of the old one, got %v", access)
	}
	expect(t, module, b, append(access,
		"delete queue to-hook--dead",
		"update function worker (routes)",
		"create alias paused", "create mapping paused--alpha",
		"delete alias to-hook", "delete mapping to-hook--alpha",
	)...)
	awstest.Apply(t, module, b)
	expect(t, module, b)
}

// TestGivesUp breaks the worker, and checks that Lambda keeps the batch and moves on.
func TestGivesUp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := newHarness(t)
	b := h.Broker()
	b.Routes = []busker.Route{{Name: "fragile", Enabled: true, Sources: []string{"alpha"}, Destination: b.Destinations[0], Attempts: 2}}
	awstest.Apply(t, h.module, b)

	s, err := h.module.connect(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	mappings, err := mappingHandler{s}.all(ctx)
	if err != nil || len(mappings) != 1 {
		t.Fatalf("got %d mappings, %v", len(mappings), err)
	}
	var broken bytes.Buffer
	z := zip.NewWriter(&broken)
	bootstrap, err := z.Create("bootstrap")
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(second(bootstrap.Write([]byte("not a program"))), z.Close()); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(
		s.worker.UpdateMapping(ctx, &lambda.UpdateEventSourceMappingInput{UUID: mappings[0].UUID, MaximumRetryAttempts: aws.Int32(1)}),
		second(s.worker.Lambda.UpdateFunctionCode(ctx, &lambda.UpdateFunctionCodeInput{FunctionName: aws.String(awsworker.FunctionName(h.Deployment)), ZipFile: broken.Bytes()})),
	); err != nil {
		t.Fatal(err)
	}

	publish := func(subject string) string {
		e, err := busker.NewEvent("alpha", conformance.Types[0], subject, map[string]any{"n": 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := kit.Retry(ctx, time.Minute, func(error) bool { return true }, func() error { return h.PublishAs(ctx, "alpha", e) }); err != nil {
			t.Fatal(err)
		}
		return e.ID
	}
	lost := publish("lost")
	client, err := kgo.NewClient(append(reach(h.Config, h.brokers, h.dial), kgo.ConsumeTopics(failuresName(h.Deployment)), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	wait, cancel := context.WithTimeout(ctx, h.Timing().Arrive)
	defer cancel()
	fetched := client.PollRecords(wait, 1)
	if err := fetched.Err(); err != nil {
		t.Fatalf("Lambda didn't put the batch in the topic: %v", err)
	}
	var kept struct{ Payload string }
	var batch struct{ Records map[string][]record }
	var e busker.Event
	if err := errors.Join(json.Unmarshal(fetched.Records()[0].Value, &kept), json.Unmarshal([]byte(kept.Payload), &batch)); err != nil {
		t.Fatal(err)
	}
	for _, records := range batch.Records {
		if err := json.Unmarshal(records[0].Value, &e); err != nil {
			t.Fatal(err)
		}
	}
	if e.ID != lost {
		t.Errorf("the topic has event %q, want %q", e.ID, lost)
	}

	awstest.Apply(t, h.module, b) // puts the worker and the retries back
	next := publish("next")
	if err := kit.Until(ctx, h.Timing().Arrive, func() (bool, error) {
		got, err := h.Received(ctx, "hook")
		return len(got) == 1 && strings.Contains(string(got[0]), next), err
	}); err != nil {
		t.Errorf("the event after it didn't arrive: %v", err)
	}
}

// second drops the result of an AWS call, leaving its error.
func second[T any](_ T, err error) error { return err }
