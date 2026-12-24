//go:build live

package awstest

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
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/conformance"
	"github.com/henryupton/busker/modules/internal/awskit"
)

// Sink is the half of a conformance.Harness that's the same on each AWS bus. It receives
// HTTP deliveries with an API Gateway endpoint that copies each request into a queue, along
// with the header that should hold the secret.
type Sink struct {
	*Fixture
	URL      string
	received map[string][]string
	configs  map[string]aws.Config // by source, so each role is assumed once
}

// NewReceiver makes a Sink for a bus in another cloud. Its broker and publishers are no use.
func NewReceiver(t *testing.T) *Sink {
	t.Helper()
	return NewSink(t, connect(t))
}

func NewSink(t *testing.T, f *Fixture) *Sink {
	t.Helper()
	s := &Sink{Fixture: f, received: map[string][]string{}, configs: map[string]aws.Config{}}
	s.queue(t, s.Prefix+".fifo")
	s.queue(t, s.Prefix+"-hook")
	s.URL = s.endpoint(t)
	return s
}

func (s *Sink) queue(t *testing.T, name string) {
	t.Helper()
	attributes := map[string]string{}
	if strings.HasSuffix(name, ".fifo") {
		attributes["FifoQueue"] = "true"
	}
	out, err := s.Queues.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: &name, Attributes: attributes})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.Queues.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl}); err != nil {
			t.Error(err)
		}
	})
}

// endpoint accepts POST /ok, and /ledger for events that have to stay in order. Anything else
// gets a 404.
func (s *Sink) endpoint(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	name := s.Prefix + "-endpoint"
	if _, err := s.IAM.CreateRole(ctx, &iam.CreateRoleInput{RoleName: &name, AssumeRolePolicyDocument: aws.String(awskit.Document(
		awskit.Statement{Effect: "Allow", Principal: map[string]string{"Service": "apigateway.amazonaws.com"}, Action: "sts:AssumeRole"},
	))}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.IAM.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &name, PolicyName: aws.String("send")}); awskit.Gone(err) != nil {
			t.Error(err)
		}
		if _, err := s.IAM.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &name}); err != nil {
			t.Error(err)
		}
	})
	if _, err := s.IAM.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &name, PolicyName: aws.String("send"), PolicyDocument: aws.String(awskit.Document(
		awskit.Statement{Effect: "Allow", Action: "sqs:SendMessage", Resource: []string{s.ARN("sqs", s.Prefix+"-hook"), s.ARN("sqs", s.Prefix+".fifo")}},
	))}); err != nil {
		t.Fatal(err)
	}

	api := s.gateway(t, http.MethodPost, "", map[string]any{"name": name, "protocolType": "HTTP"})
	path := "/" + api["apiId"].(string)
	t.Cleanup(func() { s.gateway(t, http.MethodDelete, path, nil) })
	for route, queue := range map[string]string{"POST /ok": s.Prefix + "-hook", "POST /ledger": s.Prefix + ".fifo"} {
		url, err := awskit.QueueHandler{SQS: s.Queues}.URL(ctx, queue)
		if err != nil {
			t.Fatal(err)
		}
		message := map[string]string{
			"QueueUrl": *url, "MessageBody": "$request.body",
			"MessageAttributes": `{"key":{"DataType":"String","StringValue":"${request.header.Api-Key}"}}`,
		}
		if strings.HasSuffix(queue, ".fifo") {
			message["MessageGroupId"], message["MessageDeduplicationId"] = "all", "$context.requestId"
		}
		integration := s.gateway(t, http.MethodPost, path+"/integrations", map[string]any{
			"integrationType": "AWS_PROXY", "integrationSubtype": "SQS-SendMessage", "payloadFormatVersion": "1.0",
			"credentialsArn":    "arn:" + awskit.Partition(s.Region) + ":iam::" + s.Account + ":role/" + name,
			"requestParameters": message,
		})
		s.gateway(t, http.MethodPost, path+"/routes", map[string]any{"routeKey": route, "target": "integrations/" + integration["integrationId"].(string)})
	}
	s.gateway(t, http.MethodPost, path+"/stages", map[string]any{"stageName": "$default", "autoDeploy": true})
	return api["apiEndpoint"].(string)
}

// gateway calls the API Gateway API directly, which saves an SDK package for a few calls.
func (s *Sink) gateway(t *testing.T, method, path string, body map[string]any) map[string]any {
	t.Helper()
	ctx := context.Background()
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://apigateway."+s.Region+".amazonaws.com/v2/apis"+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	creds, err := s.Config.Credentials.Retrieve(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	if err := v4.NewSigner().SignHTTP(ctx, creds, req, hex.EncodeToString(sum[:]), "apigateway", s.Region, time.Now()); err != nil {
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

func (s *Sink) Broker() busker.Broker {
	b := s.Fixture.Broker(s.URL + "/ok")
	b.Routes = nil
	for i := range b.Sources {
		b.Sources[i].Events = conformance.Types
	}
	broken := b.Destinations[0]
	broken.Name, broken.Endpoint.Address = "broken", s.URL+"/broken"
	b.Destinations = append(b.Destinations, broken)
	return b
}

func (s *Sink) Timing() conformance.Timing { return conformance.Timing{} }

// As returns credentials for one of the sources.
func (s *Sink) As(source string) aws.Config {
	cfg, ok := s.configs[source]
	if !ok {
		cfg = s.Config.Copy()
		role := map[string]string{"alpha": s.Alpha, "beta": s.Beta}[source]
		cfg.Credentials = aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(sts.NewFromConfig(s.Config), role))
		s.configs[source] = cfg
	}
	return cfg
}

func (s *Sink) Received(ctx context.Context, destination string) ([]json.RawMessage, error) {
	name := map[string]string{"hook": s.Prefix + "-hook", "ledger": s.Prefix + ".fifo"}[destination]
	bodies, err := s.Drain(ctx, name)
	var out []json.RawMessage
	for _, b := range bodies {
		out = append(out, json.RawMessage(b))
	}
	return out, err
}

// Drain moves what's in a queue into memory, and returns everything it has ever held.
func (s *Sink) Drain(ctx context.Context, name string) ([]string, error) {
	url, err := awskit.QueueHandler{SQS: s.Queues}.URL(ctx, name)
	if err != nil {
		return nil, err
	}
	for {
		out, err := s.Queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: 1, MessageAttributeNames: []string{"All"}})
		if err != nil {
			return nil, err
		}
		if len(out.Messages) == 0 {
			return s.received[name], nil
		}
		for _, m := range out.Messages {
			if key, ok := m.MessageAttributes["key"]; ok && aws.ToString(key.StringValue) != s.Token {
				return nil, fmt.Errorf("%s got an event without the right secret: %s", name, *m.Body)
			}
			s.received[name] = append(s.received[name], *m.Body)
			if _, err := s.Queues.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: url, ReceiptHandle: m.ReceiptHandle}); err != nil {
				return nil, err
			}
		}
	}
}
