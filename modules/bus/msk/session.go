package msk

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/kafka"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awsworker"
	"github.com/henryupton/busker/reconcile"
)

// session is everything the handlers share: where they work, and the AWS clients.
type session struct {
	awskit.Scope
	config  Config
	worker  *awsworker.Worker
	kafka   *kafka.Client
	iam     *iam.Client
	queues  *sqs.Client
	started time.Time // new subscriptions get events from here on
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
	if err := awskit.CheckCredentials(ctx, cfg, c.AccountID); err != nil {
		return nil, err
	}
	scope := awskit.Scope{Region: c.Region, Account: c.AccountID, Deployment: b.Bus.Name}
	return &session{
		Scope: scope, config: c, worker: awsworker.New(scope, b.Bus.Driver, b.Worker, cfg, iamCfg),
		kafka: kafka.NewFromConfig(cfg), iam: iam.NewFromConfig(iamCfg), queues: sqs.NewFromConfig(cfg), started: time.Now(),
	}, nil
}

// kinds is in creation order.
func (s *session) kinds() []reconcile.Kind {
	worker := s.worker.Kinds()
	for i, k := range worker {
		if k.Name == "worker-role" {
			worker[i].Handler = roleHandler{k.Handler, s.worker}
		}
	}
	return slices.Concat([]reconcile.Kind{
		{Name: "topic", Handler: topicHandler{s}, Together: true},
		{Name: "publish-policy", Handler: awskit.PublishPolicyHandler{Scope: s.Scope, IAM: s.iam, Document: publishDocument, Read: readPublishDocument}},
		{Name: "queue", Handler: awskit.QueueHandler{Scope: s.Scope, SQS: s.queues}},
	}, worker, []reconcile.Kind{
		{Name: "alias", Handler: aliasHandler{s}},
		{Name: "mapping", Handler: mappingHandler{s}},
	})
}
