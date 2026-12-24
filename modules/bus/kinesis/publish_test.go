package kinesis

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
)

// fakeStreams is too busy for an event as many times as busy says.
type fakeStreams struct {
	busy     map[string]int
	requests []string
}

func (f *fakeStreams) PutRecords(_ context.Context, in *kinesis.PutRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.PutRecordsOutput, error) {
	out := &kinesis.PutRecordsOutput{}
	request := awskit.LastPart(*in.StreamARN) + ":"
	for _, r := range in.Records {
		var e busker.Event
		if err := json.Unmarshal(r.Data, &e); err != nil {
			return nil, err
		}
		request += " " + e.ID + "@" + *r.PartitionKey
		if f.busy[e.ID] > 0 {
			f.busy[e.ID]--
			out.Records = append(out.Records, types.PutRecordsResultEntry{ErrorCode: aws.String("ProvisionedThroughputExceededException"), ErrorMessage: aws.String("slow down")})
			continue
		}
		out.Records = append(out.Records, types.PutRecordsResultEntry{SequenceNumber: aws.String("1")})
	}
	f.requests = append(f.requests, request)
	return out, nil
}

func event(t *testing.T, source, id, subject string, data any) busker.Event {
	t.Helper()
	e, err := busker.NewEvent(source, "made", subject, data)
	if err != nil {
		t.Fatal(err)
	}
	e.ID = id
	return e
}

func TestPublish(t *testing.T) {
	f := &fakeStreams{busy: map[string]int{"a1": 1}}
	p := publisher{f, offline().Scope, 3}
	err := p.Publish(context.Background(), event(t, "billing", "a1", "a", 1), event(t, "orders", "o1", "a", 1), event(t, "billing", "a2", "a", 1), event(t, "billing", "b1", strings.Repeat("é", 300), 1))
	if err != nil {
		t.Fatal(err)
	}
	long := partitionKey("billing", strings.Repeat("é", 300))
	if len(long) != 64 || partitionKey("billing", "two words") != "billing/two words" {
		t.Errorf("got partition key %s", long)
	}
	want := []string{
		"busker-prod--billing: a1@billing/a b1@" + long, // Kinesis can refuse one and take the next, so a2 waits for a1
		"busker-prod--billing: a1@billing/a",
		"busker-prod--billing: a2@billing/a",
		"busker-prod--orders: o1@orders/a",
	}
	if !reflect.DeepEqual(f.requests, want) {
		t.Errorf("sent %q\nwant %q", f.requests, want)
	}
	f.requests = nil
	err = p.Publish(context.Background(), event(t, "billing", "big", "a", strings.Repeat("x", 1<<20)))
	if err == nil || !strings.Contains(err.Error(), "Kinesis allows 1048576") || f.requests != nil {
		t.Errorf("got %v after %v", err, f.requests)
	}
}
