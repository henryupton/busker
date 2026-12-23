//go:build live

package eventbridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	v2types "github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/reconcile"
)

// These tests create real resources and delete them again. They need:
//
//	BUSKER_TEST_ACCOUNT, BUSKER_TEST_REGION  where to run
//	AWS_PROFILE                              credentials for everything
//	BUSKER_TEST_IAM_PROFILE                  credentials for IAM, if they're separate
type fixture struct {
	*session
	module Bus
	cfg    aws.Config
	bus    busker.Bus
	prefix string // for things busker doesn't own, such as the publishers' roles
	alpha  string // role ARNs
	beta   string
	secret string
	token  string // the secret's value
}

func setUp(t *testing.T) *fixture {
	t.Helper()
	ctx := context.Background()
	load := func(options ...func(*config.LoadOptions) error) aws.Config {
		cfg, err := config.LoadDefaultConfig(ctx, options...)
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	cfg := load()
	iamCfg := cfg
	if p := os.Getenv("BUSKER_TEST_IAM_PROFILE"); p != "" {
		iamCfg = load(config.WithSharedConfigProfile(p))
	}
	random := make([]byte, 3)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	dep := "t" + hex.EncodeToString(random)
	with, err := json.Marshal(Config{Region: os.Getenv("BUSKER_TEST_REGION"), AccountID: os.Getenv("BUSKER_TEST_ACCOUNT")})
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{bus: busker.Bus{Name: dep, Driver: "eventbridge", RetentionDays: 1, With: with}, prefix: "busker-test-" + dep}
	connect := func(ctx context.Context, b busker.Bus) (*session, error) { return newSession(ctx, b, cfg, iamCfg) }
	f.module = Bus{connect: connect}
	if f.session, err = connect(ctx, f.bus); err != nil {
		t.Fatal(err)
	}
	f.cfg = cfg
	f.cfg.Region = f.region
	t.Logf("deployment %s", dep)

	f.token = rand.Text()
	f.secret = f.keep(t, f.prefix, f.token)
	f.alpha, f.beta = f.role(t, "alpha"), f.role(t, "beta")
	return f
}

// keep stores a made-up secret and returns a reference to it.
func (f *fixture) keep(t *testing.T, name, value string) string {
	t.Helper()
	ctx := context.Background()
	if _, err := f.secrets.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: &name, SecretString: &value}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.secrets.DeleteSecret(ctx, &secretsmanager.DeleteSecretInput{SecretId: &name, ForceDeleteWithoutRecovery: aws.Bool(true)}); err != nil {
			t.Error(err)
		}
	})
	return secretStore + name
}

// role makes a publisher's role that the test itself can assume.
func (f *fixture) role(t *testing.T, name string) string {
	t.Helper()
	ctx := context.Background()
	me, err := sts.NewFromConfig(f.cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatal(err)
	}
	who := *me.Arn
	if strings.Contains(who, ":assumed-role/") {
		role, err := f.iam.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String(strings.Split(who, "/")[1])})
		if err != nil {
			t.Fatal(err)
		}
		who = *role.Role.Arn
	}
	name = f.prefix + "-" + name
	out, err := f.iam.CreateRole(ctx, &iam.CreateRoleInput{RoleName: &name, AssumeRolePolicyDocument: aws.String(document(
		statement{Effect: "Allow", Principal: map[string]string{"AWS": who}, Action: "sts:AssumeRole"},
	))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.iam.DeleteRole(ctx, &iam.DeleteRoleInput{RoleName: &name}); err != nil {
			t.Error(err)
		}
	})
	return *out.Role.Arn
}

// broker sends alpha to an HTTP endpoint, and alpha and beta to a FIFO queue.
func (f *fixture) broker(url string) busker.Broker {
	http := busker.Destination{Name: "hook", Driver: "http", Enabled: true, Endpoint: busker.Endpoint{Port: "http", Address: url, AuthHeader: "Api-Key", Secret: f.secret}}
	queue := busker.Destination{Name: "ledger", Driver: "aws-sqs", Enabled: true, Endpoint: busker.Endpoint{Port: "aws-sqs", Address: f.arn("sqs", f.prefix+".fifo")}}
	return busker.Broker{
		Bus: f.bus,
		Sources: []busker.Source{
			{Name: "alpha", Enabled: true, Events: []string{"made", "sold"}, Principal: busker.Principal{Kind: "aws-iam", ID: f.alpha}},
			{Name: "beta", Enabled: true, Events: []string{"made"}, Principal: busker.Principal{Kind: "aws-iam", ID: f.beta}},
		},
		Destinations: []busker.Destination{http, queue},
		Routes: []busker.Route{
			{Name: "to-hook", Enabled: true, Sources: []string{"alpha"}, Types: []string{"made"}, Destination: http, Attempts: 5, Payload: map[string]any{"id": "$.id"}, Labels: map[string]string{"team": "crm"}},
			{Name: "to-ledger", Enabled: true, Sources: []string{"alpha", "beta"}, Destination: queue, Ordered: true, Attempts: 5},
			{Name: "paused", Enabled: false, Sources: []string{"alpha"}, Destination: http, Attempts: 5},
		},
	}
}

func (f *fixture) apply(t *testing.T, b busker.Broker) {
	t.Helper()
	start := time.Now()
	plan, err := f.module.Plan(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.module.Apply(context.Background(), b, plan); err != nil {
		t.Fatal(err)
	}
	t.Logf("applied %d changes in %.0fs", len(plan.Changes), time.Since(start).Seconds())
}

func (f *fixture) destroy(t *testing.T, b busker.Broker) {
	b.Teardown = true
	f.apply(t, b)
	left, err := reconcile.Live(context.Background(), f.kinds(), b.Bus.Name)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range left {
		t.Errorf("%s %s is still there", r.Kind, r.Name)
	}
}

// expect checks a plan, given as "update subscriber to-ledger--alpha (attempts)" and so on.
// Names leave out the deployment's prefix and any hash.
func (f *fixture) expect(t *testing.T, b busker.Broker, want ...string) {
	t.Helper()
	plan, err := f.module.Plan(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, c := range plan.Changes {
		r := c.Resource()
		name := strings.TrimPrefix(r.Name, busker.Prefix(b.Bus.Name))
		if r.Kind == "subscriber" || r.Kind == "delivery-role" {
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

func TestLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := setUp(t)
	b := f.broker("https://example.com/events")
	t.Cleanup(func() { f.destroy(t, b) })

	f.apply(t, b)
	f.expect(t, b)

	// Everything that can change in place.
	b.Bus.RetentionDays, b.Bus.Labels = 2, map[string]string{"team": "platform"}
	b.Routes[0].Attempts, b.Routes[0].Types, b.Routes[0].Payload = 3, []string{"made", "sold"}, nil
	b.Routes[0].Labels = map[string]string{"owner": "crm"}
	b.Routes[0].Destination.Endpoint.Address, b.Routes[0].Destination.Endpoint.MaxPerSecond = "https://example.com/v2", 7
	b.Sources[1].Principal.ID = f.alpha // alpha's role publishes for both
	f.expect(t, b,
		"update bus bus (labels,retention_days)",
		"update publish-policy publish--"+f.prefix+"-alpha (sources)",
		"delete publish-policy publish--"+f.prefix+"-beta",
		"update queue to-hook--dead (labels)",
		"update api-destination hook (max_per_second,url)",
		"update subscriber to-hook--alpha (attempts,labels,transform,types)",
	)
	f.apply(t, b)
	f.expect(t, b)

	// Changes made behind busker's back, and a rotated secret.
	subs, err := reconcile.Live(ctx, []reconcile.Kind{{Name: "subscriber", Handler: subscriberHandler{f.session}}}, b.Bus.Name)
	if err != nil {
		t.Fatal(err)
	}
	arn, err := subscriberHandler{f.session}.subscriberARN(ctx, busker.Name(b.Bus.Name, 256, "bus"), subs[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	busARN, err := f.busARN(ctx, busker.Name(b.Bus.Name, 256, "bus"))
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		second(f.buses.UpdateSubscriber(ctx, &eventbridgev2.UpdateSubscriberInput{SubscriberArn: &arn, State: v2types.SubscriberStateStopped})),
		second(f.buses.PutResourcePolicy(ctx, &eventbridgev2.PutResourcePolicyInput{ResourceArn: &busARN, PolicyDocument: aws.String(busDocument(busARN, map[string][]string{f.beta: {"beta"}}))})),
		second(f.secrets.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{SecretId: &f.prefix, SecretString: aws.String("another made-up value")})),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	name := strings.TrimPrefix(subs[0].Name, busker.Prefix(b.Bus.Name))
	f.expect(t, b,
		"update bus bus (publishers)",
		"update connection hook (secret_version)",
		"update subscriber "+name[:strings.LastIndex(name, "--")]+" (drift)",
	)
	f.apply(t, b)
	f.expect(t, b)

	// A new destination and ordering, a subscription removed and one turned on.
	b.Routes[1].Destination, b.Routes[1].Ordered = b.Routes[0].Destination, false
	b.Routes[2].Enabled, b.Routes[2].Destination = true, b.Routes[0].Destination
	b.Routes = b.Routes[1:]
	f.expect(t, b,
		"create queue to-ledger--dead", "delete queue to-ledger--dead.fifo", "delete queue to-hook--dead",
		"create delivery-role to-ledger--deliver", "delete delivery-role to-ledger--deliver", "delete delivery-role to-hook--deliver", "create delivery-role paused--deliver",
		"create subscriber to-ledger--alpha", "create subscriber to-ledger--beta", "create subscriber paused--alpha",
		"delete subscriber to-ledger--alpha", "delete subscriber to-ledger--beta", "delete subscriber to-hook--alpha",
	)
	f.apply(t, b)
	f.expect(t, b)
}

// second drops the result of an AWS call, leaving its error.
func second[T any](_ T, err error) error { return err }

// A queue with one of our names but no tag belongs to someone else.
func TestNotOurs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := setUp(t)
	name := busker.Name(f.bus.Name, 75, "to-hook", "dead")
	out, err := f.queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &name})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := f.queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl}); err != nil {
			t.Error(err) // also fails if busker had deleted it
		}
	})
	b := f.broker("https://example.com/events")
	for _, b.Teardown = range []bool{false, true} {
		// SQS can take a while to list a new queue.
		deadline := time.Now().Add(time.Minute)
		for {
			_, err := f.module.Plan(ctx, b)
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
