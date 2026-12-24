package kinesis

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

func offline() *session {
	return &session{Scope: awskit.Scope{Region: "ap-southeast-2", Account: "111111111111", Deployment: "prod"}}
}

func ofKind(t *testing.T, kind string) []busker.Resource {
	t.Helper()
	all, err := resources(example())
	if err != nil {
		t.Fatal(err)
	}
	var out []busker.Resource
	for _, r := range all {
		if r.Kind == kind {
			out = append(out, r)
		}
	}
	return out
}

func liveMapping(spec mappingSpec) types.EventSourceMappingConfiguration {
	return types.EventSourceMappingConfiguration{
		EventSourceArn: aws.String("arn:aws:kinesis:ap-southeast-2:111111111111:stream/" + spec.Stream + "/consumer/" + spec.Consumer + ":1798069171"),
		State:          aws.String("Enabled"), FilterCriteria: criteria(spec), FunctionResponseTypes: responseTypes, BatchSize: aws.Int32(batchSize),
		MaximumBatchingWindowInSeconds: aws.Int32(0), ParallelizationFactor: aws.Int32(1), MaximumRetryAttempts: aws.Int32(-1), MaximumRecordAgeInSeconds: aws.Int32(-1),
	}
}

// What busker writes has to read back the same, or every plan shows a change.
func TestMappingReadsBack(t *testing.T) {
	h := mappingHandler{offline()}
	mappings := ofKind(t, "mapping")
	for _, r := range mappings {
		spec, err := kit.SpecOf[mappingSpec](r)
		if err != nil {
			t.Fatal(err)
		}
		if plan := reconcile.Diff([]busker.Resource{r}, []busker.Resource{h.describe(liveMapping(spec), true)}); len(plan.Changes) > 0 {
			t.Errorf("%s: %+v", r.Name, plan.Changes[0])
		}
	}
	spec, err := kit.SpecOf[mappingSpec](mappings[0])
	if err != nil {
		t.Fatal(err)
	}
	for want, change := range map[string]func(m *types.EventSourceMappingConfiguration){
		"state":    func(m *types.EventSourceMappingConfiguration) { m.State = aws.String("Disabled") },
		"batching": func(m *types.EventSourceMappingConfiguration) { m.ParallelizationFactor = aws.Int32(2) },
		"retries":  func(m *types.EventSourceMappingConfiguration) { m.MaximumRetryAttempts = aws.Int32(3) },
		"response": func(m *types.EventSourceMappingConfiguration) { m.FunctionResponseTypes = nil },
		"filter":   func(m *types.EventSourceMappingConfiguration) { m.FilterCriteria = nil },
	} {
		m := liveMapping(spec)
		change(&m)
		if got := h.describe(m, true).Spec["drift"]; got != want {
			t.Errorf("got drift %q, want %q", got, want)
		}
	}
	if got := h.describe(liveMapping(spec), false).Spec["drift"]; got != "consumer" {
		t.Errorf("got drift %q when the consumer has been replaced", got)
	}
}

func TestWorkerAccessReadsBack(t *testing.T) {
	h := workerAccessHandler{offline()}
	for _, spec := range []workerAccessSpec{
		{Queues: []string{"arn:aws:sqs:ap-southeast-2:111111111111:ledger.fifo"}, Secrets: []string{"arn:aws:secretsmanager:us-east-1:111111111111:secret:x-AbCdEf", "crm/api-key"}},
		{Secrets: []string{"crm/api-key"}},
	} {
		doc := h.document(spec)
		if got := h.parse(doc); !reflect.DeepEqual(got, spec) {
			t.Errorf("got %+v, want %+v from %s", got, spec, doc)
		}
		if got := h.parse(strings.Replace(doc, "GetSecretValue", "*", 1)); !reflect.DeepEqual(got, workerAccessSpec{}) {
			t.Errorf("an edited policy read back as %+v", got)
		}
	}
}

func TestNamesIn(t *testing.T) {
	for arn, want := range map[string][2]string{
		"arn:aws:kinesis:ap-southeast-2:111111111111:stream/busker-prod--billing/consumer/busker-prod--crm:1798069171": {"busker-prod--billing", "busker-prod--crm"},
		"arn:aws:kinesis:ap-southeast-2:111111111111:stream/busker-prod--billing":                                      {"", ""},
		"arn:aws:sqs:ap-southeast-2:111111111111:queue":                                                                {"", ""},
		"": {"", ""},
	} {
		if stream, consumer := namesIn(arn); stream != want[0] || consumer != want[1] {
			t.Errorf("%s: got %s, %s", arn, stream, consumer)
		}
	}
}

func TestSettingsReadBackFromTheFunction(t *testing.T) {
	settings := worker.Settings(example())
	code, err := pack(bytes.Repeat([]byte("busker "), 100_000), settings)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := pack(bytes.Repeat([]byte("busker "), 100_000), settings); err != nil || !bytes.Equal(code, again) {
		t.Error("the same input gave a different file")
	}
	read, requests := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		counted := &counter{ResponseWriter: w}
		http.ServeContent(counted, r, "code.zip", time.Time{}, bytes.NewReader(code))
		read += counted.n
	}))
	defer server.Close()
	got, err := readSettings(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, settings) {
		t.Errorf("got %+v\nwant %+v", got, settings)
	}
	t.Logf("read %d of %d bytes in %d requests", read, len(code), requests)
}

type counter struct {
	http.ResponseWriter
	n int
}

func (c *counter) Write(p []byte) (int, error) {
	n, err := c.ResponseWriter.Write(p)
	c.n += n
	return n, err
}

func TestReport(t *testing.T) {
	b := example()
	got, err := Bus{}.Report(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	const streams = "arn:aws:kinesis:ap-southeast-2:111111111111:stream/busker-prod--"
	want := "Publish to these streams:\n\nbilling: " + streams + "billing\norders: " + streams + "orders\n\n" +
		"These roles are in other AWS accounts, so they each need a policy there too:\n\narn:aws:iam::222222222222:role/orders\n"
	if !strings.HasPrefix(got, want) || !strings.Contains(got, `"kms:GenerateDataKey","Resource":"`+testKey) {
		t.Errorf("got %s", got)
	}
}
