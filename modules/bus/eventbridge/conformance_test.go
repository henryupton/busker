//go:build live

package eventbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/conformance"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, newHarness(t))
}

// harness receives HTTP deliveries with an API Gateway endpoint that copies each request
// into a queue, along with the header that should hold the secret.
type harness struct {
	*fixture
	url      string
	received map[string][]string
	configs  map[string]aws.Config // by source, so each role is assumed once
}

func newHarness(t *testing.T) *harness {
	h := &harness{fixture: setUp(t), received: map[string][]string{}, configs: map[string]aws.Config{}}
	h.queue(t, h.prefix+".fifo")
	h.queue(t, h.prefix+"-hook")
	h.url = h.endpoint(t)
	t.Cleanup(func() { h.destroy(t, h.Broker()) }) // in case the suite stopped early
	return h
}

func (h *harness) queue(t *testing.T, name string) {
	t.Helper()
	attributes := map[string]string{}
	if strings.HasSuffix(name, ".fifo") {
		attributes["FifoQueue"] = "true"
	}
	out, err := h.queues.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: &name, Attributes: attributes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := h.queues.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl}); err != nil {
			t.Error(err)
		}
	})
}

// endpoint accepts POST /ok. Anything else gets a 404.
func (h *harness) endpoint(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	name := h.prefix + "-endpoint"
	if _, err := h.iam.CreateRole(ctx, &iam.CreateRoleInput{RoleName: &name, AssumeRolePolicyDocument: aws.String(document(
		statement{Effect: "Allow", Principal: map[string]string{"Service": "apigateway.amazonaws.com"}, Action: "sts:AssumeRole"},
	))}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := h.iam.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &name, PolicyName: aws.String("send")}); gone(err) != nil {
			t.Error(err)
		}
		if _, err := h.iam.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &name}); err != nil {
			t.Error(err)
		}
	})
	if _, err := h.iam.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &name, PolicyName: aws.String("send"), PolicyDocument: aws.String(document(
		statement{Effect: "Allow", Action: "sqs:SendMessage", Resource: h.arn("sqs", h.prefix+"-hook")},
	))}); err != nil {
		t.Fatal(err)
	}
	queue, err := queueHandler{h.session}.url(ctx, h.prefix+"-hook")
	if err != nil {
		t.Fatal(err)
	}

	api := h.gateway(t, http.MethodPost, "", map[string]any{"name": name, "protocolType": "HTTP"})
	path := "/" + api["apiId"].(string)
	t.Cleanup(func() { h.gateway(t, http.MethodDelete, path, nil) })
	integration := h.gateway(t, http.MethodPost, path+"/integrations", map[string]any{
		"integrationType": "AWS_PROXY", "integrationSubtype": "SQS-SendMessage", "payloadFormatVersion": "1.0",
		"credentialsArn": "arn:" + partition(h.region) + ":iam::" + h.account + ":role/" + name,
		"requestParameters": map[string]string{
			"QueueUrl": *queue, "MessageBody": "$request.body",
			"MessageAttributes": `{"key":{"DataType":"String","StringValue":"${request.header.Api-Key}"}}`,
		},
	})
	h.gateway(t, http.MethodPost, path+"/routes", map[string]any{"routeKey": "POST /ok", "target": "integrations/" + integration["integrationId"].(string)})
	h.gateway(t, http.MethodPost, path+"/stages", map[string]any{"stageName": "$default", "autoDeploy": true})
	return api["apiEndpoint"].(string)
}

// gateway calls the API Gateway API directly, which saves an SDK package for a few calls.
func (h *harness) gateway(t *testing.T, method, path string, body map[string]any) map[string]any {
	t.Helper()
	ctx := context.Background()
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://apigateway."+h.region+".amazonaws.com/v2/apis"+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	creds, err := h.cfg.Credentials.Retrieve(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	if err := v4.NewSigner().SignHTTP(ctx, creds, req, hex.EncodeToString(sum[:]), "apigateway", h.region, time.Now()); err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode > 299 {
		t.Fatalf("%s %s: %s %s %v", method, path, resp.Status, raw, err)
	}
	var out map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func (h *harness) Module() busker.BusModule { return h.module }

func (h *harness) Broker() busker.Broker {
	b := h.broker(h.url + "/ok")
	b.Routes = nil
	for i := range b.Sources {
		b.Sources[i].Events = conformance.Types
	}
	broken := b.Destinations[0]
	broken.Name, broken.Endpoint.Address = "broken", h.url+"/broken"
	b.Destinations = append(b.Destinations, broken)
	return b
}

func (h *harness) as(ctx context.Context, source string) (aws.Config, string, error) {
	arn, err := h.busARN(ctx, busker.Name(h.bus.Name, 256, "bus"))
	cfg, ok := h.configs[source]
	if !ok {
		cfg = h.cfg.Copy()
		role := map[string]string{"alpha": h.alpha, "beta": h.beta}[source]
		cfg.Credentials = aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(sts.NewFromConfig(h.cfg), role))
		h.configs[source] = cfg
	}
	return cfg, arn, err
}

func (h *harness) PublishAs(ctx context.Context, source string, e busker.Event) error {
	cfg, arn, err := h.as(ctx, source)
	if err != nil {
		return err
	}
	return NewPublisher(cfg, arn).Publish(ctx, e)
}

func (h *harness) Forge(ctx context.Context, source string, e busker.Event) error {
	cfg, arn, err := h.as(ctx, source)
	if err != nil {
		return err
	}
	in, err := entry(e)
	if err != nil {
		return err
	}
	in.Metadata["ce-source"] = source
	out, err := eventbridgev2.NewFromConfig(cfg).PutRawEvents(ctx, &eventbridgev2.PutRawEventsInput{EventBusArn: &arn, Entries: []types.PutRawEventsRequestEntry{in}})
	if err == nil && out.FailedEntryCount > 0 {
		err = fmt.Errorf("%s: %s", *out.Entries[0].ErrorCode, *out.Entries[0].ErrorMessage)
	}
	return err
}

func (h *harness) Received(ctx context.Context, destination string) ([]json.RawMessage, error) {
	name := map[string]string{"hook": h.prefix + "-hook", "ledger": h.prefix + ".fifo"}[destination]
	bodies, err := h.drain(ctx, name)
	var out []json.RawMessage
	for _, b := range bodies {
		out = append(out, json.RawMessage(b))
	}
	return out, err
}

func (h *harness) DeadLetters(ctx context.Context, route string) ([]conformance.DeadLetter, error) {
	bodies, err := h.drain(ctx, busker.Name(h.bus.Name, 75, route, "dead"))
	var out []conformance.DeadLetter
	for _, b := range bodies {
		var record struct {
			RetryAttempts  int
			FailedMessages []struct{ DeduplicationID string }
		}
		if err := json.Unmarshal([]byte(b), &record); err != nil {
			return nil, err
		}
		for _, m := range record.FailedMessages {
			_, id, _ := strings.Cut(m.DeduplicationID, "/")
			out = append(out, conformance.DeadLetter{EventID: id, Attempts: record.RetryAttempts + 1})
		}
	}
	return out, err
}

// drain moves what's in a queue into memory, and returns everything it has ever held.
func (h *harness) drain(ctx context.Context, name string) ([]string, error) {
	url, err := queueHandler{h.session}.url(ctx, name)
	if err != nil {
		return nil, err
	}
	for {
		out, err := h.queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: 1, MessageAttributeNames: []string{"All"}})
		if err != nil {
			return nil, err
		}
		if len(out.Messages) == 0 {
			return h.received[name], nil
		}
		for _, m := range out.Messages {
			if key, ok := m.MessageAttributes["key"]; ok && aws.ToString(key.StringValue) != h.token {
				return nil, fmt.Errorf("%s got an event without the right secret: %s", name, *m.Body)
			}
			h.received[name] = append(h.received[name], *m.Body)
			if _, err := h.queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: url, ReceiptHandle: m.ReceiptHandle}); err != nil {
				return nil, err
			}
		}
	}
}
