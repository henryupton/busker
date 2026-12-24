//go:build live

package pubsub

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"google.golang.org/api/googleapi"
	"google.golang.org/api/iam/v1"
	"google.golang.org/api/secretmanager/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// fixture is a deployment to test with. The tests need what awstest needs, because AWS is
// where they receive events, and:
//
//	BUSKER_TEST_PROJECT, BUSKER_TEST_GCP_REGION  where to run
//	BUSKER_TEST_MEMBER                           you, such as user:someone@example.com
//	BUSKER_TEST_GCP_TOKEN                        an access token, or leave it out to use the usual credentials
type fixture struct {
	*session
	bus         busker.Bus
	prefix      string // for things busker doesn't own, such as the publishers' accounts
	alpha, beta string // the publishers' email addresses
}

func setUp(t *testing.T) (*fixture, Bus) {
	t.Helper()
	ctx := context.Background()
	random := make([]byte, 3)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	project, region, name := os.Getenv("BUSKER_TEST_PROJECT"), os.Getenv("BUSKER_TEST_GCP_REGION"), "t"+hex.EncodeToString(random)
	client := &http.Client{Transport: gcpkit.Patient(bearer(os.Getenv("BUSKER_TEST_GCP_TOKEN")))}
	if os.Getenv("BUSKER_TEST_GCP_TOKEN") == "" {
		var err error
		if client, err = gcpkit.NewClient(ctx, project); err != nil {
			t.Fatal(err)
		}
	}
	with, err := json.Marshal(Config{Project: project, Region: region})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{bus: busker.Bus{Name: name, Driver: "pubsub", RetentionDays: 1, With: with}, prefix: "busker-test-" + name}
	connect := func(ctx context.Context, b busker.Broker) (*session, error) { return newSession(ctx, b, client) }
	if f.session, err = connect(ctx, busker.Broker{Bus: f.bus}); err != nil {
		t.Fatal(err)
	}
	t.Logf("deployment %s", name)
	f.alpha, f.beta = f.account(t, "alpha"), f.account(t, "beta")
	return f, Bus{connect: connect}
}

// bearer is an access token, which goes on every request.
type bearer string

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(req)
}

// account makes a publisher's service account.
func (f *fixture) account(t *testing.T, name string) string {
	t.Helper()
	ctx := context.Background()
	made, err := f.accounts.Create("projects/"+f.Project, &iam.CreateServiceAccountRequest{
		AccountId: f.prefix + "-" + name, ServiceAccount: &iam.ServiceAccount{Description: "For busker's tests"},
	}).Context(ctx).Do()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.accounts.Delete(made.Name).Context(ctx).Do(); err != nil {
			t.Error(err)
		}
	})
	return made.Email
}

// allow lets you act as a publisher, which only the tests that publish need.
func (f *fixture) allow(t *testing.T, email string) {
	t.Helper()
	ctx := context.Background()
	if err := f.retry(ctx, func() error {
		return gcpkit.SetPolicy(ctx, f.http, "https://iam.googleapis.com/v1/projects/"+f.Project+"/serviceAccounts/"+email, gcpkit.Policy{Bindings: []gcpkit.Binding{
			{Role: "roles/iam.serviceAccountTokenCreator", Members: []string{os.Getenv("BUSKER_TEST_MEMBER")}},
		}})
	}); err != nil {
		t.Fatal(err)
	}
}

// as gives credentials for a publisher. A new account takes a minute or two to allow it.
func (f *fixture) as(ctx context.Context, email string) (*http.Client, error) {
	var token struct{ AccessToken string }
	err := kit.Retry(ctx, 5*time.Minute, func(err error) bool { return gcpkit.IsStatus(err, http.StatusForbidden, http.StatusNotFound) }, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/"+email+":generateAccessToken",
			bytes.NewReader([]byte(`{"scope":["https://www.googleapis.com/auth/pubsub"]}`)))
		if err != nil {
			return err
		}
		resp, err := f.http.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if err := googleapi.CheckResponse(resp); err != nil {
			return err
		}
		return json.NewDecoder(resp.Body).Decode(&token)
	})
	return &http.Client{Transport: gcpkit.Patient(bearer(token.AccessToken))}, err
}

// keep stores a secret and returns a reference to it.
func (f *fixture) keep(t *testing.T, name, value string) string {
	t.Helper()
	ctx := context.Background()
	made, err := f.secrets.Create("projects/"+f.Project, &secretmanager.Secret{Replication: &secretmanager.Replication{Automatic: &secretmanager.Automatic{}}}).SecretId(name).Context(ctx).Do()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.secrets.Delete(made.Name).Context(ctx).Do(); err != nil {
			t.Error(err)
		}
	})
	if _, err := f.secrets.AddVersion(made.Name, &secretmanager.AddSecretVersionRequest{Payload: &secretmanager.SecretPayload{Data: base64.StdEncoding.EncodeToString([]byte(value))}}).Context(ctx).Do(); err != nil {
		t.Fatal(err)
	}
	return gcpkit.SecretStore + name
}

func (f *fixture) sources() []busker.Source {
	return []busker.Source{
		{Name: "alpha", Enabled: true, Events: []string{"made", "sold"}, Principal: busker.Principal{Kind: "gcp-service-account", ID: f.alpha}},
		{Name: "beta", Enabled: true, Events: []string{"made"}, Principal: busker.Principal{Kind: "gcp-service-account", ID: f.beta}},
	}
}

func hook(name, url, secret string) busker.Destination {
	return busker.Destination{Name: name, Driver: "http", Enabled: true, Endpoint: busker.Endpoint{Port: "http", Address: url, AuthHeader: "Api-Key", Secret: secret}}
}
