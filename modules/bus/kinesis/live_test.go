//go:build live

package kinesis

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/lambda"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/conformance"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awstest"
)

// These tests create real resources and delete them again. awstest says what they need.
func setUp(t *testing.T) (*awstest.Fixture, Bus) {
	t.Helper()
	f := awstest.New(t, "kinesis")
	return f, Bus{connect: func(ctx context.Context, b busker.Broker) (*session, error) {
		return newSession(ctx, b, f.Config, f.IAMConfig)
	}}
}

// build makes the worker that gets deployed.
func build(t *testing.T) busker.Worker {
	t.Helper()
	path := filepath.Join(t.TempDir(), "busker")
	cmd := exec.Command("go", "build", "-o", path, "github.com/henryupton/busker/cmd/busker")
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	w, err := worker.Finder{File: path}.Find()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func expect(t *testing.T, module Bus, b busker.Broker, want ...string) {
	t.Helper()
	awstest.Expect(t, module, b, nil, want...)
}

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, newHarness(t))
}

// harness adds to awstest.Sink what's particular to Kinesis.
type harness struct {
	*awstest.Sink
	module Bus
	worker busker.Worker
}

func newHarness(t *testing.T) *harness {
	f, module := setUp(t)
	h := &harness{Sink: awstest.NewSink(t, f), module: module, worker: build(t)}
	t.Cleanup(func() { awstest.Destroy(t, module, h.Broker()) }) // in case the suite stopped early
	return h
}

func (h *harness) Module() busker.BusModule { return h.module }

func (h *harness) Broker() busker.Broker {
	b := h.Sink.Broker()
	b.Worker = h.worker
	return b
}

// Timing allows for Lambda taking a minute or more to start reading.
func (h *harness) Timing() conformance.Timing {
	return conformance.Timing{Arrive: 4 * time.Minute, Quiet: 20 * time.Second, Poll: time.Second}
}

func (h *harness) PublishAs(ctx context.Context, source string, e busker.Event) error {
	return NewPublisher(h.As(source), h.Account, h.Deployment).Publish(ctx, e)
}

// Forge puts an event in another source's stream.
func (h *harness) Forge(ctx context.Context, source string, e busker.Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = kinesis.NewFromConfig(h.As(source)).PutRecord(ctx, &kinesis.PutRecordInput{
		StreamARN: aws.String(h.ARN("kinesis", "stream/"+streamName(h.Deployment, source))), PartitionKey: &e.Subject, Data: data,
	})
	return err
}

func (h *harness) DeadLetters(ctx context.Context, route string) ([]conformance.DeadLetter, error) {
	bodies, err := h.Drain(ctx, deadLetterName(h.Deployment, route))
	var out []conformance.DeadLetter
	for _, b := range bodies {
		var d deadLetter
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
	b.Worker = build(t)
	t.Cleanup(func() { awstest.Destroy(t, module, b) })

	awstest.Apply(t, module, b)
	expect(t, module, b)

	// Everything that can change in place.
	b.Bus.RetentionDays, b.Bus.Labels = 2, map[string]string{"team": "platform"}
	b.Sources[1].Enabled = false
	b.Sources[0].Labels = map[string]string{"owner": "finance"}
	b.Routes[0].Attempts, b.Routes[0].Types, b.Routes[0].Payload = 3, []string{"made", "sold"}, nil
	b.Routes[0].Labels = map[string]string{"owner": "crm"}
	b.Routes[1].Sources = []string{"alpha"}
	expect(t, module, b,
		"update stream alpha (labels,retention_days)",
		"update stream beta (publisher,retention_days)",
		"update queue to-hook--dead (labels)",
		"update log-group /aws/lambda/busker-"+f.Deployment+"--worker (labels)",
		"update function worker (labels,routes)",
		"update consumer to-hook--alpha (labels)",
		"update mapping to-hook--alpha (types)",
		"delete consumer to-ledger--beta",
		"delete mapping to-ledger--beta",
	)
	awstest.Apply(t, module, b)
	expect(t, module, b)

	// Changes made behind busker's back.
	s, err := module.connect(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	mappings, err := mappingHandler{s}.all(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream, consumer := namesIn(*mappings[0].EventSourceArn)
	name := functionName(f.Deployment)
	alpha := s.streamARN(streamName(f.Deployment, "alpha"))
	for _, err := range []error{
		second(s.lambda.UpdateEventSourceMapping(ctx, &lambda.UpdateEventSourceMappingInput{UUID: mappings[0].UUID, Enabled: aws.Bool(false)})),
		second(s.lambda.UpdateFunctionConfiguration(ctx, &lambda.UpdateFunctionConfigurationInput{FunctionName: &name, MemorySize: aws.Int32(256)})),
		second(s.streams.PutResourcePolicy(ctx, &kinesis.PutResourcePolicyInput{ResourceARN: &alpha, Policy: aws.String(publishDocument(alpha, f.Beta))})),
		second(s.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &name, PolicyName: aws.String(basePolicy), PolicyDocument: aws.String(strings.Replace(workerRoleHandler{s}.document(workerRoleSpec{}), "sqs:SendMessage", "sqs:*", 1))})),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	expect(t, module, b,
		"update stream alpha (publisher)",
		"update worker-role worker (drift)",
		"update function worker (drift)",
		"update mapping "+strings.TrimPrefix(pairName(f.Deployment, consumer, stream), busker.Prefix(f.Deployment))+" (drift)",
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
		"create consumer paused--alpha", "create mapping paused--alpha",
		"delete consumer to-hook--alpha", "delete mapping to-hook--alpha",
	)...)
	awstest.Apply(t, module, b)
	expect(t, module, b)
}

// second drops the result of an AWS call, leaving its error.
func second[T any](_ T, err error) error { return err }
