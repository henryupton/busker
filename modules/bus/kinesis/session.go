package kinesis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/reconcile"
)

// session is everything the handlers share: where they work, and the AWS clients.
type session struct {
	awskit.Scope
	worker busker.Worker

	streams *kinesis.Client
	lambda  *lambda.Client
	logs    *cloudwatchlogs.Client
	iam     *iam.Client
	queues  *sqs.Client
	secrets *secretsmanager.Client

	started   time.Time // new subscriptions get events from here on
	roleReady time.Time // when IAM should have spread the last change to the worker's role
}

// open loads the usual AWS credentials and refuses ones for another account.
func open(ctx context.Context, b busker.Broker) (*session, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	return newSession(ctx, b, cfg, cfg)
}

// newSession takes separate credentials for IAM, because some organisations split them.
func newSession(ctx context.Context, b busker.Broker, cfg, iamCfg aws.Config) (*session, error) {
	c, err := busker.DecodeWith[Config](b.Bus.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	cfg.Region, iamCfg.Region = c.Region, c.Region
	cfg.RetryMaxAttempts = 10 // Kinesis allows only five of most calls a second
	if err := awskit.CheckCredentials(ctx, cfg, c.AccountID); err != nil {
		return nil, err
	}
	return &session{
		Scope: awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Bus.Name}, worker: b.Worker,
		streams: kinesis.NewFromConfig(cfg), lambda: lambda.NewFromConfig(cfg), logs: cloudwatchlogs.NewFromConfig(cfg),
		iam: iam.NewFromConfig(iamCfg), queues: sqs.NewFromConfig(cfg), secrets: secretsmanager.NewFromConfig(cfg),
		started: time.Now(),
	}, nil
}

// kinds is in creation order.
func (s *session) kinds() []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "stream", Handler: streamHandler{s}},
		{Name: "queue", Handler: awskit.QueueHandler{Scope: s.Scope, SQS: s.queues}},
		{Name: "log-group", Handler: logGroupHandler{s}},
		{Name: "worker-role", Handler: workerRoleHandler{s}},
		{Name: "worker-access", Handler: workerAccessHandler{s}},
		{Name: "function", Handler: functionHandler{s}},
		{Name: "consumer", Handler: consumerHandler{s}},
		{Name: "mapping", Handler: mappingHandler{s}},
	}
}

func (s *session) streamARN(name string) string { return s.ARN("kinesis", "stream/"+name) }

func (s *session) functionARN() string {
	return s.ARN("lambda", "function:"+functionName(s.Deployment))
}

// checkSecrets finds a misspelt secret before every event that needs it is dead-lettered.
func (s *session) checkSecrets(ctx context.Context, routes []busker.Route) error {
	seen := []string{}
	for _, r := range routes {
		name, ok := strings.CutPrefix(r.Destination.Endpoint.Secret, awskit.SecretStore)
		if !ok || !r.Enabled || slices.Contains(seen, name) {
			continue
		}
		seen = append(seen, name)
		if _, err := s.secrets.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: &name}); err != nil {
			return fmt.Errorf("destination %q: secret %s: %w", r.Destination.Name, name, err)
		}
	}
	return nil
}

var errNotYet = errors.New("AWS is still working on it")

// until repeats ready until it's true.
func until(ctx context.Context, limit time.Duration, ready func() (bool, error)) error {
	return awskit.Retry(ctx, limit, func(err error) bool { return errors.Is(err, errNotYet) }, func() error {
		ok, err := ready()
		if err == nil && !ok {
			err = errNotYet
		}
		return err
	})
}

// roleChanged notes that the worker's role needs time before it can be relied on. A failed
// delivery uses up one of an event's attempts.
func (s *session) roleChanged() { s.roleReady = time.Now().Add(15 * time.Second) }

func (s *session) waitForRole(ctx context.Context) error {
	return pause.For(ctx, time.Until(s.roleReady))
}
