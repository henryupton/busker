package awssqs

import (
	"encoding/json"
	"testing"

	"github.com/henryupton/busker"
)

func TestEndpoint(t *testing.T) {
	tests := []struct{ with, address, err string }{
		{`{"arn":"arn:aws:sqs:ap-southeast-2:111111111111:ledger"}`, "arn:aws:sqs:ap-southeast-2:111111111111:ledger", ""},
		{`{"arn":"arn:aws:sqs:ap-southeast-2:111111111111:ledger.fifo"}`, "arn:aws:sqs:ap-southeast-2:111111111111:ledger.fifo", ""},
		{`{}`, "", `arn is required`},
		{`{"arn":"https://sqs.ap-southeast-2.amazonaws.com/111111111111/ledger"}`, "", `arn "https://sqs.ap-southeast-2.amazonaws.com/111111111111/ledger" isn't an SQS queue ARN`},
	}
	for _, tt := range tests {
		got, err := Destination{}.Endpoint(busker.Destination{With: json.RawMessage(tt.with)})
		if tt.err != "" {
			if err == nil || err.Error() != tt.err {
				t.Errorf("%s: got error %v, want %s", tt.with, err, tt.err)
			}
			continue
		}
		if err != nil || got != (busker.Endpoint{Port: "aws-sqs", Address: tt.address}) {
			t.Errorf("%s: got %+v, %v", tt.with, got, err)
		}
	}
}

func TestInput(t *testing.T) {
	in := input(busker.Message{ID: "shop/e 1", Body: []byte("{}")})
	if in.MessageGroupId != nil || in.MessageDeduplicationId != nil || *in.MessageBody != "{}" {
		t.Errorf("a standard queue refuses a group: %+v", in)
	}
	in = input(busker.Message{ID: "shop/e 1", Group: "shop/o-1", Body: []byte("{}")})
	if *in.MessageGroupId != "shop/o-1" || len(*in.MessageDeduplicationId) != 64 {
		t.Errorf("got %s, %s", *in.MessageGroupId, *in.MessageDeduplicationId)
	}
}
