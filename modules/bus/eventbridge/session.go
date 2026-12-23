package eventbridge

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	classic "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/reconcile"
)

// session is everything the handlers share: where they work, and the AWS clients.
type session struct {
	awskit.Scope

	buses   *eventbridgev2.Client
	classic *classic.Client // API destinations and connections aren't in the new API
	iam     *iam.Client
	queues  *sqs.Client
	secrets *secretsmanager.Client

	mu        sync.Mutex
	busARNs   map[string]string
	roleReady time.Time // when IAM should have spread the newest delivery role
	drained   bool
}

// open loads the usual AWS credentials and refuses ones for another account.
func open(ctx context.Context, b busker.Bus) (*session, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	return newSession(ctx, b, cfg, cfg)
}

// newSession takes separate credentials for IAM, because some organisations split them.
func newSession(ctx context.Context, b busker.Bus, cfg, iamCfg aws.Config) (*session, error) {
	c, err := busker.DecodeWith[Config](b.With)
	if err != nil {
		return nil, fmt.Errorf("with: %w", err)
	}
	cfg.Region, iamCfg.Region = c.Region, c.Region
	if err := awskit.CheckCredentials(ctx, cfg, c.AccountID); err != nil {
		return nil, err
	}
	return &session{
		Scope: awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Name},
		buses: eventbridgev2.NewFromConfig(cfg), classic: classic.NewFromConfig(cfg), iam: iam.NewFromConfig(iamCfg),
		queues: sqs.NewFromConfig(cfg), secrets: secretsmanager.NewFromConfig(cfg),
		busARNs: map[string]string{},
	}, nil
}

func (s *session) deadLetterQueues() awskit.QueueHandler {
	return awskit.QueueHandler{Scope: s.Scope, SQS: s.queues}
}

// kinds is in creation order.
func (s *session) kinds() []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "bus", Handler: busHandler{s}},
		{Name: "publish-policy", Handler: publishPolicyHandler{s}},
		{Name: "queue", Handler: s.deadLetterQueues()},
		{Name: "connection", Handler: connectionHandler{s}},
		{Name: "api-destination", Handler: apiDestinationHandler{s}},
		{Name: "delivery-role", Handler: deliveryRoleHandler{s}},
		{Name: "subscriber", Handler: subscriberHandler{s}},
	}
}

// busARN looks a bus up by name, because its ARN has a generated ID. It returns "" if
// there's no such bus.
func (s *session) busARN(ctx context.Context, name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if arn := s.busARNs[name]; arn != "" {
		return arn, nil
	}
	arn, err := findBus(ctx, s.buses, s.Account, name)
	if arn != "" {
		s.busARNs[name] = arn
	}
	return arn, err
}

func findBus(ctx context.Context, client *eventbridgev2.Client, account, name string) (string, error) {
	pages := eventbridgev2.NewListEventBusesPaginator(client, &eventbridgev2.ListEventBusesInput{NamePrefix: &name})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return "", err
		}
		for _, b := range page.EventBuses {
			if aws.ToString(b.Name) == name && aws.ToString(b.EventBusAccountId) == account {
				return *b.EventBusArn, nil
			}
		}
	}
	return "", nil
}
