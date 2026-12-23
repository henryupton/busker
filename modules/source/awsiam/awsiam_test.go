package awsiam

import (
	"encoding/json"
	"testing"

	"github.com/henryupton/busker"
)

func TestPrincipal(t *testing.T) {
	tests := []struct{ with, id, err string }{
		{`{"role_arn":"arn:aws:iam::111111111111:role/billing"}`, "arn:aws:iam::111111111111:role/billing", ""},
		{`{"role_arn":"arn:aws-cn:iam::111111111111:role/team/billing"}`, "arn:aws-cn:iam::111111111111:role/team/billing", ""},
		{`{}`, "", `role_arn is required`},
		{`{"role_arn":"arn:aws:iam::111111111111:user/billing"}`, "", `role_arn "arn:aws:iam::111111111111:user/billing" isn't an IAM role ARN`},
		{`{"role_arn":"arn:aws:iam::111111111111:role/*"}`, "", `role_arn "arn:aws:iam::111111111111:role/*" isn't an IAM role ARN`},
		{`{"role_arn":"arn:aws:iam::111111111111:role/*/billing"}`, "", `role_arn "arn:aws:iam::111111111111:role/*/billing" isn't an IAM role ARN`},
	}
	for _, tt := range tests {
		got, err := Source{}.Principal(busker.Source{With: json.RawMessage(tt.with)})
		if tt.err != "" {
			if err == nil || err.Error() != tt.err {
				t.Errorf("%s: got error %v, want %s", tt.with, err, tt.err)
			}
			continue
		}
		if err != nil || got != (busker.Principal{Kind: "aws-iam", ID: tt.id}) {
			t.Errorf("%s: got %+v, %v", tt.with, got, err)
		}
	}
}
