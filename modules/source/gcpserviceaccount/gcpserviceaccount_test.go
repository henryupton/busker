package gcpserviceaccount

import (
	"encoding/json"
	"testing"

	"github.com/henryupton/busker"
)

func TestPrincipal(t *testing.T) {
	for email, ok := range map[string]bool{
		"billing@my-project.iam.gserviceaccount.com":         true,
		"111111111111-compute@developer.gserviceaccount.com": true,
		"my-project@appspot.gserviceaccount.com":             true,
		"":                                                   false,
		"someone@example.com":                                false,
		"serviceAccount:billing@my-project.iam.gserviceaccount.com": false,
		"*@my-project.iam.gserviceaccount.com":                      false,
	} {
		with, err := json.Marshal(Config{Email: email})
		if err != nil {
			t.Fatal(err)
		}
		got, err := Source{}.Principal(busker.Source{With: with})
		if (err == nil) != ok || ok && got != (busker.Principal{Kind: "gcp-service-account", ID: email}) {
			t.Errorf("%s: got %+v, %v", email, got, err)
		}
	}
}
