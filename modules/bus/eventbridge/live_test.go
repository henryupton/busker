//go:build live

package eventbridge

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	v2types "github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awstest"
	"github.com/henryupton/busker/reconcile"
)

// These tests create real resources and delete them again. awstest says what they need.
func setUp(t *testing.T) (*awstest.Fixture, Bus) {
	t.Helper()
	f := awstest.New(t, "eventbridge", nil)
	return f, Bus{connect: func(ctx context.Context, b busker.Bus) (*session, error) {
		return newSession(ctx, b, f.Config, f.IAMConfig)
	}}
}

func expect(t *testing.T, module Bus, b busker.Broker, want ...string) {
	t.Helper()
	awstest.Expect(t, module, b, []string{"subscriber", "delivery-role"}, want...)
}

func TestLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f, module := setUp(t)
	b := f.Broker("https://example.com/events")
	t.Cleanup(func() { awstest.Destroy(t, module, b) })

	awstest.Apply(t, module, b)
	expect(t, module, b)

	// Everything that can change in place.
	b.Bus.RetentionDays, b.Bus.Labels = 2, map[string]string{"team": "platform"}
	b.Routes[0].Attempts, b.Routes[0].Types, b.Routes[0].Payload = 3, []string{"made", "sold"}, nil
	b.Routes[0].Labels = map[string]string{"owner": "crm"}
	b.Routes[0].Destination.Endpoint.Address, b.Routes[0].Destination.Endpoint.MaxPerSecond = "https://example.com/v2", 7
	b.Sources[1].Principal.ID = f.Alpha // alpha's role publishes for both
	expect(t, module, b,
		"update bus bus (labels,retention_days)",
		"update publish-policy publish--"+f.Prefix+"-alpha (sources)",
		"delete publish-policy publish--"+f.Prefix+"-beta",
		"update queue to-hook--dead (labels)",
		"update api-destination hook (max_per_second,url)",
		"update subscriber to-hook--alpha (attempts,labels,transform,types)",
	)
	awstest.Apply(t, module, b)
	expect(t, module, b)

	// Changes made behind busker's back, and a rotated secret.
	s, err := module.connect(ctx, b.Bus)
	if err != nil {
		t.Fatal(err)
	}
	subs, err := reconcile.Live(ctx, []reconcile.Kind{{Name: "subscriber", Handler: subscriberHandler{s}}}, b.Bus.Name)
	if err != nil {
		t.Fatal(err)
	}
	arn, err := subscriberHandler{s}.subscriberARN(ctx, busker.Name(b.Bus.Name, 256, "bus"), subs[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	busARN, err := s.busARN(ctx, busker.Name(b.Bus.Name, 256, "bus"))
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		second(s.buses.UpdateSubscriber(ctx, &eventbridgev2.UpdateSubscriberInput{SubscriberArn: &arn, State: v2types.SubscriberStateStopped})),
		second(s.buses.PutResourcePolicy(ctx, &eventbridgev2.PutResourcePolicyInput{ResourceArn: &busARN, PolicyDocument: aws.String(busDocument(busARN, map[string][]string{f.Beta: {"beta"}}))})),
		second(f.Secrets.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{SecretId: &f.Prefix, SecretString: aws.String("another made-up value")})),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	name := strings.TrimPrefix(subs[0].Name, busker.Prefix(b.Bus.Name))
	expect(t, module, b,
		"update bus bus (publishers)",
		"update connection hook (secret_version)",
		"update subscriber "+name[:strings.LastIndex(name, "--")]+" (drift)",
	)
	awstest.Apply(t, module, b)
	expect(t, module, b)

	// A new destination and ordering, a subscription removed and one turned on.
	b.Routes[1].Destination, b.Routes[1].Ordered = b.Routes[0].Destination, false
	b.Routes[2].Enabled, b.Routes[2].Destination = true, b.Routes[0].Destination
	b.Routes = b.Routes[1:]
	expect(t, module, b,
		"create queue to-ledger--dead", "delete queue to-ledger--dead.fifo", "delete queue to-hook--dead",
		"create delivery-role to-ledger--deliver", "delete delivery-role to-ledger--deliver", "delete delivery-role to-hook--deliver", "create delivery-role paused--deliver",
		"create subscriber to-ledger--alpha", "create subscriber to-ledger--beta", "create subscriber paused--alpha",
		"delete subscriber to-ledger--alpha", "delete subscriber to-ledger--beta", "delete subscriber to-hook--alpha",
	)
	awstest.Apply(t, module, b)
	expect(t, module, b)
}

// second drops the result of an AWS call, leaving its error.
func second[T any](_ T, err error) error { return err }

func TestNotOurs(t *testing.T) {
	t.Parallel()
	f, module := setUp(t)
	f.ExpectNotOurs(t, module, f.Broker("https://example.com/events"))
}
