package awsworker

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
	"github.com/henryupton/busker/modules/internal/awskit"
)

func offline() *Worker {
	return &Worker{Scope: awskit.Scope{Region: "ap-southeast-2", Account: "111111111111", Deployment: "prod"}, driver: "kinesis"}
}

// The longest delivery has to fit in one run, or an event could never be given up on.
func TestTheMostAttemptsFitInOneRun(t *testing.T) {
	longest := busker.Route{Attempts: maxAttempts}.LongestDelivery()
	if longest.Seconds() > functionTimeout-60 {
		t.Errorf("%d attempts can take %v, and a run is %d seconds", maxAttempts, longest, functionTimeout)
	}
}

// What busker writes has to read back the same, or every plan shows a change.
func TestAccessReadsBack(t *testing.T) {
	h := accessHandler{offline()}
	for _, spec := range []accessSpec{
		{Queues: []string{"arn:aws:sqs:ap-southeast-2:111111111111:ledger.fifo"}, Secrets: []string{"arn:aws:secretsmanager:us-east-1:111111111111:secret:x-AbCdEf", "crm/api-key"}},
		{Secrets: []string{"crm/api-key"}},
	} {
		doc := h.document(spec)
		if got := h.parse(doc); !reflect.DeepEqual(got, spec) {
			t.Errorf("got %+v, want %+v from %s", got, spec, doc)
		}
		if got := h.parse(strings.Replace(doc, "GetSecretValue", "*", 1)); !reflect.DeepEqual(got, accessSpec{}) {
			t.Errorf("an edited policy read back as %+v", got)
		}
	}
}

func TestFilterReadsBack(t *testing.T) {
	f := Filter("value")
	for _, want := range [][]string{nil, {"invoice_paid"}, {"invoice_paid", "refund_issued"}} {
		if source, got, ok := f.Read(f.Criteria("billing", want)); source != "billing" || !reflect.DeepEqual(got, want) || !ok {
			t.Errorf("%v read back as %s, %v, %v", want, source, got, ok)
		}
	}
	for _, c := range []*types.FilterCriteria{
		nil, {}, Filter("data").Criteria("billing", nil),
		{Filters: []types.Filter{{Pattern: aws.String(`{"value":{"source":["billing"],"subject":["x"]}}`)}}},
		{Filters: []types.Filter{{Pattern: aws.String(`{"value":{"source":["billing","orders"]}}`)}}},
	} {
		if _, _, ok := f.Read(c); ok {
			t.Errorf("%+v isn't one of busker's", c)
		}
	}
}

func TestSettingsReadBackFromTheFunction(t *testing.T) {
	settings := busker.Broker{
		Bus: busker.Bus{Name: "prod", Driver: "kinesis", With: []byte(`{"region":"ap-southeast-2"}`)},
		Routes: []busker.Route{{
			Name: "crm-invoice-paid", Enabled: true, Sources: []string{"billing"}, Types: []string{"invoice_paid"}, Attempts: 5, Payload: map[string]any{"email": "$.data.customer.email"},
			Destination: busker.Destination{Name: "crm", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{Port: "http", Address: "https://crm.example.com/events"}},
		}},
	}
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
