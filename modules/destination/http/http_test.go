package http

import (
	"encoding/json"
	"testing"

	"github.com/henryupton/busker"
)

func TestEndpoint(t *testing.T) {
	tests := []struct {
		with string
		want busker.Endpoint
		err  string
	}{
		{`{"url":"https://crm.example.com/events"}`, busker.Endpoint{Port: "http", Address: "https://crm.example.com/events"}, ""},
		{
			`{"url":"https://crm.example.com","auth":{"header":"Api-Key","secret":"aws-secretsmanager:crm/api-key"},"max_per_second":50}`,
			busker.Endpoint{Port: "http", Address: "https://crm.example.com", AuthHeader: "Api-Key", Secret: "aws-secretsmanager:crm/api-key", MaxPerSecond: 50}, "",
		},
		{`{}`, busker.Endpoint{}, `url is required`},
		{`{"url":"http://crm.example.com"}`, busker.Endpoint{}, `url must start with https://`},
		{`{"url":"https://"}`, busker.Endpoint{}, `url has no host`},
		{`{"url":"https://me:pass@crm.example.com"}`, busker.Endpoint{}, `url can't hold a username or password, so use auth`},
		{`{"url":"https://crm.example.com","auth":{"header":"Api-Key"}}`, busker.Endpoint{}, `auth needs both header and secret`},
		{`{"url":"https://crm.example.com","auth":{"header":"Api-Key","secret":"hunter2"}}`, busker.Endpoint{}, `auth.secret must say where the secret is kept, such as aws-secretsmanager:crm/api-key`},
		{`{"url":"https://crm.example.com","auth":{"header":"Api Key","secret":"aws-secretsmanager:x"}}`, busker.Endpoint{}, `auth.header "Api Key" isn't a header name`},
		{`{"url":"https://crm.example.com","max_per_second":0}`, busker.Endpoint{}, `max_per_second must be at least 1`},
	}
	for _, tt := range tests {
		got, err := Destination{}.Endpoint(busker.Destination{With: json.RawMessage(tt.with)})
		if tt.err != "" {
			if err == nil || err.Error() != tt.err {
				t.Errorf("%s: got error %v, want %s", tt.with, err, tt.err)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("%s: got %+v, %v", tt.with, got, err)
		}
	}
}
