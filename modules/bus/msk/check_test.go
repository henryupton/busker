package msk

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/henryupton/busker"
)

func TestCheck(t *testing.T) {
	tests := []struct {
		name   string
		change func(b *busker.Broker)
		want   string
	}{
		{"valid", func(*busker.Broker) {}, ""},
		{"attempts", func(b *busker.Broker) { b.Routes[0].Attempts = 21 }, `subscription "crm-invoice-paid": attempts can be 20 at most on MSK`},
		{"unordered to a FIFO queue", func(b *busker.Broker) { b.Routes[1].Ordered = false },
			`subscription "ledger-all": destination "ledger" is a FIFO queue, so set ordered: true`},
		{"a secret in Google Cloud", func(b *busker.Broker) { b.Routes[0].Destination.Endpoint.Secret = "gcp-secretmanager:crm" },
			`subscription "crm-invoice-paid": destination "crm": the worker runs in AWS, so it can't read a secret from Google Cloud`},
		{"another account", func(b *busker.Broker) { b.Sources[0].Principal.ID = "arn:aws:iam::222222222222:role/billing" },
			`source "billing": its role is in another AWS account, and on MSK it has to be in the cluster's`},
		{"a hundred mappings", func(b *busker.Broker) { addRoutes(b, 97) }, ""},
		{"too many mappings", func(b *busker.Broker) { addRoutes(b, 98) },
			"bus: counting each source a subscription names, there are 101 to read, and Lambda allows 100"},
		{"too many sources for one role", func(b *busker.Broker) {
			for i := range 60 {
				s := b.Sources[0]
				s.Name = fmt.Sprintf("webhooks-%02d", i)
				b.Sources = append(b.Sources, s)
			}
		}, "arn:aws:iam::111111111111:role/billing publishes for 62 sources, which needs a policy of 6163 characters, and IAM allows 6144. Use a second role"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := example()
			tt.change(&b)
			errs := Bus{}.Check(b)
			if tt.want == "" && len(errs) == 0 {
				return
			}
			if len(errs) != 1 || errs[0].Error() != tt.want {
				t.Errorf("got  %v\nwant %s", errs, tt.want)
			}
		})
	}
}

func addRoutes(b *busker.Broker, n int) {
	for i := range n {
		r := b.Routes[0]
		r.Name = fmt.Sprint("copy-", i)
		b.Routes = append(b.Routes, r)
	}
}

func TestConfig(t *testing.T) {
	const here = `"region":"ap-southeast-2","account_id":"111111111111"`
	for with, want := range map[string]string{
		`{` + here + `,"cluster_arn":"` + testCluster + `"}`:                 "",
		`{` + here + `,"cluster_arn":"` + testCluster + `","partitions":12}`: "",
		`{` + here + `,"cluster_arn":"` + testCluster + `","partitions":-1}`: "partitions must be at least 1",
		`{` + here + `}`:                        "cluster_arn is required",
		`{` + here + `,"cluster_arn":"events"}`: "isn't an MSK cluster's ARN",
		`{"region":"us-east-1","account_id":"111111111111","cluster_arn":"` + testCluster + `"}`:      "different account or Region",
		`{"region":"ap-southeast-2","account_id":"222222222222","cluster_arn":"` + testCluster + `"}`: "different account or Region",
	} {
		b := example()
		b.Bus.With = json.RawMessage(with)
		errs := Bus{}.Check(b)
		if want == "" && len(errs) > 0 || want != "" && (len(errs) != 1 || !strings.Contains(errs[0].Error(), want)) {
			t.Errorf("%s: got %v", with, errs)
		}
	}
}
