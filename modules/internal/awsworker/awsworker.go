// Package awsworker puts busker worker on AWS Lambda, for the AWS buses that can't deliver
// events themselves.
package awsworker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
	"github.com/henryupton/busker/internal/worker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

// Worker is a deployment's Lambda function and what it needs: a role and a log group.
type Worker struct {
	awskit.Scope
	Lambda *lambda.Client

	driver  string // the bus module's name
	build   busker.Worker
	logs    *cloudwatchlogs.Client
	iam     *iam.Client
	secrets *secretsmanager.Client

	roleReady time.Time // when IAM should have spread the last change to the role
}

// New takes separate credentials for IAM, because some organisations split them.
func New(s awskit.Scope, driver string, build busker.Worker, cfg, iamCfg aws.Config) *Worker {
	return &Worker{
		Scope: s, driver: driver, build: build,
		Lambda: lambda.NewFromConfig(cfg), logs: cloudwatchlogs.NewFromConfig(cfg),
		iam: iam.NewFromConfig(iamCfg), secrets: secretsmanager.NewFromConfig(cfg),
	}
}

// Kinds is in creation order.
func (w *Worker) Kinds() []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "log-group", Handler: logGroupHandler{w}},
		{Name: "worker-role", Handler: roleHandler{w}},
		{Name: "worker-access", Handler: accessHandler{w}},
		{Name: "function", Handler: functionHandler{w}},
	}
}

// A spec is what busker compares for one kind of resource. Drift names settings that busker
// always writes the same way and someone has since changed.
type (
	logGroupSpec struct {
		Labels map[string]string `json:"labels"`
		Drift  string            `json:"drift"`
	}
	roleSpec struct {
		Reads []awskit.Statement `json:"reads"` // how it gets events from the bus
		Drift string             `json:"drift"`
	}
	accessSpec struct {
		Queues  []string `json:"queues"`
		Secrets []string `json:"secrets"`
	}
	functionSpec struct {
		Worker string                  `json:"worker"`
		With   json.RawMessage         `json:"with"`
		Routes map[string]busker.Route `json:"routes"`
		Labels map[string]string       `json:"labels"`
		Drift  string                  `json:"drift"`
	}
)

func FunctionName(deployment string) string { return busker.Name(deployment, 64, "worker") }

func logGroupName(deployment string) string { return "/aws/lambda/" + FunctionName(deployment) }

// Resources is empty if nothing needs delivering. reads is what the bus lets the worker do.
func Resources(b busker.Broker, reads ...awskit.Statement) []busker.Resource {
	dep, settings := b.Bus.Name, worker.Settings(b)
	if len(settings.Routes) == 0 {
		return nil
	}
	name := FunctionName(dep)
	out := []busker.Resource{
		kit.Resource("log-group", logGroupName(dep), logGroupSpec{Labels: b.Bus.Labels}),
		kit.Resource("worker-role", name, roleSpec{Reads: reads}),
	}
	var access accessSpec
	routes := map[string]busker.Route{}
	for _, r := range settings.Routes {
		routes[r.Name] = r
		end := r.Destination.Endpoint
		if end.Port == "aws-sqs" {
			access.Queues = append(access.Queues, end.Address)
		}
		if secret, ok := strings.CutPrefix(end.Secret, awskit.SecretStore); ok {
			access.Secrets = append(access.Secrets, secret)
		}
	}
	access.Queues, access.Secrets = distinct(access.Queues), distinct(access.Secrets)
	if len(access.Queues)+len(access.Secrets) > 0 {
		out = append(out, kit.Resource("worker-access", accessName(access), access))
	}
	return append(out, kit.Resource("function", name, functionSpec{Worker: b.Worker.Version, With: settings.Bus.With, Routes: routes, Labels: b.Bus.Labels}))
}

func distinct(items []string) []string { return slices.Compact(slices.Sorted(slices.Values(items))) }

// accessName changes with what's in it. That makes a change into a new policy and then the
// end of the old one, with the function updated in between, so deliveries that are still
// using the old settings keep their permissions.
func accessName(a accessSpec) string {
	sum := sha256.Sum256([]byte(strings.Join(a.Queues, " ") + "\n" + strings.Join(a.Secrets, " ")))
	return "access-" + hex.EncodeToString(sum[:4])
}

// maxAttempts all have to fit in one 15-minute run of the worker, or an event could be
// started again forever and never be dead-lettered.
const maxAttempts = 20

// CheckRoute reports what the worker can't deliver, before anything calls AWS.
func CheckRoute(r busker.Route, bus string, f Filter) error {
	errs := []error{awskit.CheckOrdering(r)}
	if r.Attempts > maxAttempts {
		errs = append(errs, fmt.Errorf("attempts can be %d at most on %s", maxAttempts, bus))
	}
	for _, source := range r.Sources {
		if n := len(f.pattern(source, r.Types)); n > maxFilterBytes {
			errs = append(errs, fmt.Errorf("its event types need a filter of %d bytes, and Lambda allows %d. Use events: \"*\" or split it up", n, maxFilterBytes))
			break
		}
	}
	if store, _, _ := strings.Cut(r.Destination.Endpoint.Secret, ":"); store != "" {
		if _, ok := busker.LookupSecretStore(store); !ok {
			errs = append(errs, fmt.Errorf("destination %q: secret store %q isn't built into this busker", r.Destination.Name, store))
		} else if store == "gcp-secretmanager" {
			errs = append(errs, fmt.Errorf("destination %q: the worker runs in AWS, so it can't read a secret from Google Cloud", r.Destination.Name))
		}
	}
	return errors.Join(errs...)
}

// CheckSecrets finds a misspelt secret before every event that needs it is dead-lettered.
func (w *Worker) CheckSecrets(ctx context.Context, routes []busker.Route) error {
	seen := []string{}
	for _, r := range routes {
		name, ok := strings.CutPrefix(r.Destination.Endpoint.Secret, awskit.SecretStore)
		if !ok || !r.Enabled || slices.Contains(seen, name) {
			continue
		}
		seen = append(seen, name)
		if _, err := w.secrets.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: &name}); err != nil {
			return fmt.Errorf("destination %q: secret %s: %w", r.Destination.Name, name, err)
		}
	}
	return nil
}

// roleChanged notes that the role needs time before it can be relied on. A failed delivery
// uses up one of an event's attempts.
func (w *Worker) roleChanged() { w.roleReady = time.Now().Add(15 * time.Second) }

func (w *Worker) waitForRole(ctx context.Context) error {
	return pause.For(ctx, time.Until(w.roleReady))
}
