//go:build live

// Package awstest sets up what the live tests of AWS buses need, and removes it again.
package awstest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/reconcile"
)

// Fixture is a deployment to test with. The tests need:
//
//	BUSKER_TEST_ACCOUNT, BUSKER_TEST_REGION  where to run
//	AWS_PROFILE                              credentials for everything
//	BUSKER_TEST_IAM_PROFILE                  credentials for IAM, if they're separate
type Fixture struct {
	awskit.Scope
	Config, IAMConfig aws.Config
	IAM               *iam.Client
	Queues            *sqs.Client
	Secrets           *secretsmanager.Client

	Bus         busker.Bus
	Prefix      string // for things busker doesn't own, such as the publishers' roles
	Alpha, Beta string // the publishers' role ARNs
	Secret      string // a reference
	Token       string // the secret's value
}

// New takes any settings that go under with: besides the Region and the account.
func New(t *testing.T, driver string, settings map[string]string) *Fixture {
	t.Helper()
	f := connect(t)
	all := map[string]string{"region": f.Region, "account_id": f.Account}
	maps.Copy(all, settings)
	with, err := json.Marshal(all)
	if err != nil {
		t.Fatal(err)
	}
	f.Bus = busker.Bus{Name: f.Deployment, Driver: driver, RetentionDays: 1, With: with}
	f.Secret = f.keep(t, f.Prefix, f.Token)
	f.Alpha, f.Beta = f.role(t, "alpha"), f.role(t, "beta")
	return f
}

// connect only picks a name and a token. It doesn't create anything.
func connect(t *testing.T) *Fixture {
	t.Helper()
	ctx := context.Background()
	region, account := os.Getenv("BUSKER_TEST_REGION"), os.Getenv("BUSKER_TEST_ACCOUNT")
	load := func(options ...func(*config.LoadOptions) error) aws.Config {
		cfg, err := config.LoadDefaultConfig(ctx, append(options, config.WithRegion(region))...)
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	f := &Fixture{Config: load()}
	f.IAMConfig = f.Config
	if p := os.Getenv("BUSKER_TEST_IAM_PROFILE"); p != "" {
		f.IAMConfig = load(config.WithSharedConfigProfile(p))
	}
	f.IAM, f.Queues, f.Secrets = iam.NewFromConfig(f.IAMConfig), sqs.NewFromConfig(f.Config), secretsmanager.NewFromConfig(f.Config)

	random := make([]byte, 3)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	f.Scope = awskit.Scope{Region: region, Account: account, Deployment: "t" + hex.EncodeToString(random)}
	f.Prefix = "busker-test-" + f.Deployment
	t.Logf("deployment %s", f.Deployment)

	f.Token = rand.Text()
	return f
}

// keep stores a made-up secret and returns a reference to it.
func (f *Fixture) keep(t *testing.T, name, value string) string {
	t.Helper()
	ctx := context.Background()
	if _, err := f.Secrets.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: &name, SecretString: &value}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.Secrets.DeleteSecret(ctx, &secretsmanager.DeleteSecretInput{SecretId: &name, ForceDeleteWithoutRecovery: aws.Bool(true)}); err != nil {
			t.Error(err)
		}
	})
	return awskit.SecretStore + name
}

// role makes a publisher's role that the test itself can assume.
func (f *Fixture) role(t *testing.T, name string) string {
	t.Helper()
	ctx := context.Background()
	me, err := sts.NewFromConfig(f.Config).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatal(err)
	}
	who := *me.Arn
	if strings.Contains(who, ":assumed-role/") {
		role, err := f.IAM.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String(strings.Split(who, "/")[1])})
		if err != nil {
			t.Fatal(err)
		}
		who = *role.Role.Arn
	}
	name = f.Prefix + "-" + name
	out, err := f.IAM.CreateRole(ctx, &iam.CreateRoleInput{RoleName: &name, AssumeRolePolicyDocument: aws.String(awskit.Document(
		awskit.Statement{Effect: "Allow", Principal: map[string]string{"AWS": who}, Action: "sts:AssumeRole"},
	))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.IAM.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &name}); err != nil {
			t.Error(err)
		}
	})
	return *out.Role.Arn
}

// Broker sends alpha to an HTTP endpoint, and alpha and beta to a FIFO queue.
func (f *Fixture) Broker(url string) busker.Broker {
	http := busker.Destination{Name: "hook", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{Port: "http", Address: url, AuthHeader: "Api-Key", Secret: f.Secret}}
	queue := busker.Destination{Name: "ledger", Driver: "aws-sqs", Enabled: true, Endpoint: busker.Endpoint{Port: "aws-sqs", Address: f.ARN("sqs", f.Prefix+".fifo")}}
	return busker.Broker{
		Bus: f.Bus,
		Sources: []busker.Source{
			{Name: "alpha", Enabled: true, Events: []string{"made", "sold"}, Principal: busker.Principal{Kind: "aws-iam", ID: f.Alpha}},
			{Name: "beta", Enabled: true, Events: []string{"made"}, Principal: busker.Principal{Kind: "aws-iam", ID: f.Beta}},
		},
		Destinations: []busker.Destination{http, queue},
		Routes: []busker.Route{
			{Name: "to-hook", Enabled: true, Sources: []string{"alpha"}, Types: []string{"made"}, Destination: http, Attempts: 5, Payload: map[string]any{"id": "$.id"}, Labels: map[string]string{"team": "crm"}},
			{Name: "to-ledger", Enabled: true, Sources: []string{"alpha", "beta"}, Destination: queue, Ordered: true, Attempts: 5},
			{Name: "paused", Enabled: false, Sources: []string{"alpha"}, Destination: http, Attempts: 5},
		},
	}
}

// Worker builds the busker that gets deployed.
func Worker(t *testing.T) busker.Worker {
	t.Helper()
	path := filepath.Join(t.TempDir(), "busker")
	cmd := exec.Command("go", "build", "-o", path, "github.com/henryupton/busker/cmd/busker")
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	w, err := worker.Finder{File: path}.Find()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// Apply plans and applies, and fails the test if either goes wrong.
func Apply(t *testing.T, module busker.BusModule, b busker.Broker) {
	t.Helper()
	start := time.Now()
	plan, err := module.Plan(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	if err := module.Apply(context.Background(), b, plan); err != nil {
		t.Fatal(err)
	}
	t.Logf("applied %d changes in %.0fs", len(plan.Changes), time.Since(start).Seconds())
}

// Destroy removes the deployment and checks nothing is left.
func Destroy(t *testing.T, module busker.BusModule, b busker.Broker) {
	t.Helper()
	b.Teardown = true
	Apply(t, module, b)
	left, err := module.Plan(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range left.Changes {
		t.Errorf("%s %s is still there", c.Resource().Kind, c.Resource().Name)
	}
}

// Expect checks a plan, given as "update subscriber to-ledger--alpha (attempts)" and so on.
// Names leave out the deployment's prefix, and the hash on the kinds that have one.
func Expect(t *testing.T, module busker.BusModule, b busker.Broker, hashed []string, want ...string) {
	t.Helper()
	plan, err := module.Plan(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, c := range plan.Changes {
		r := c.Resource()
		name := strings.TrimPrefix(r.Name, busker.Prefix(b.Bus.Name))
		if slices.Contains(hashed, r.Kind) {
			name = name[:strings.LastIndex(name, "--")]
		}
		line := string(c.Action) + " " + r.Kind + " " + name
		if len(c.Fields) > 0 {
			line += " (" + strings.Join(c.Fields, ",") + ")"
		}
		got = append(got, line)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		raw, _ := json.MarshalIndent(plan, "", "  ")
		t.Fatalf("got\n  %s\nwant\n  %s\n%s", strings.Join(got, "\n  "), strings.Join(want, "\n  "), raw)
	}
}

// ExpectNotOurs makes a dead-letter queue with one of busker's names and no tag, then checks
// that a plan stops at it.
func (f *Fixture) ExpectNotOurs(t *testing.T, module busker.BusModule, b busker.Broker) {
	t.Helper()
	ctx := context.Background()
	name := busker.Name(f.Deployment, 75, b.Routes[0].Name, "dead")
	out, err := f.Queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &name})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.Queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl}); err != nil {
			t.Error(err) // also fails if busker had deleted it
		}
	})
	for _, b.Teardown = range []bool{false, true} {
		// SQS can take a while to list a new queue.
		deadline := time.Now().Add(time.Minute)
		for {
			_, err := module.Plan(ctx, b)
			if errors.Is(err, reconcile.ErrNotOurs{Kind: "queue", Name: name}) {
				break
			}
			if err != nil || time.Now().After(deadline) {
				t.Fatalf("got %v", err)
			}
			time.Sleep(3 * time.Second)
		}
	}
}

// WidenWorkerRole edits the worker's role the way a person might, by letting it do anything
// to its dead-letter queues.
func (f *Fixture) WidenWorkerRole(ctx context.Context, name string) error {
	in := &iam.GetRolePolicyInput{RoleName: &name, PolicyName: aws.String("worker")}
	out, err := f.IAM.GetRolePolicy(ctx, in)
	if err != nil {
		return err
	}
	doc, err := url.QueryUnescape(*out.PolicyDocument)
	if err != nil {
		return err
	}
	wider := strings.Replace(doc, "sqs:SendMessage", "sqs:*", 1)
	_, err = f.IAM.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &name, PolicyName: in.PolicyName, PolicyDocument: &wider})
	return err
}
