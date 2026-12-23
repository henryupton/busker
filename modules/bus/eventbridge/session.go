package eventbridge

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	classic "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/reconcile"
)

// session is everything the handlers share: where they work, and the AWS clients.
type session struct {
	region, account, deployment string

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
	me, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return nil, fmt.Errorf("check AWS credentials: %w", err)
	}
	if got := aws.ToString(me.Account); got != c.AccountID {
		return nil, fmt.Errorf("your AWS credentials are for account %s, and bus.yml says %s", got, c.AccountID)
	}
	return &session{
		region: c.Region, account: c.AccountID, deployment: b.Name,
		buses: eventbridgev2.NewFromConfig(cfg), classic: classic.NewFromConfig(cfg), iam: iam.NewFromConfig(iamCfg),
		queues: sqs.NewFromConfig(cfg), secrets: secretsmanager.NewFromConfig(cfg),
		busARNs: map[string]string{},
	}, nil
}

// kinds is in creation order.
func (s *session) kinds() []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "bus", Handler: busHandler{s}},
		{Name: "publish-policy", Handler: publishPolicyHandler{s}},
		{Name: "queue", Handler: queueHandler{s}},
		{Name: "connection", Handler: connectionHandler{s}},
		{Name: "api-destination", Handler: apiDestinationHandler{s}},
		{Name: "delivery-role", Handler: deliveryRoleHandler{s}},
		{Name: "subscriber", Handler: subscriberHandler{s}},
	}
}

func partition(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(region, "us-gov-"):
		return "aws-us-gov"
	}
	return "aws"
}

func (s *session) arn(service, resource string) string {
	return "arn:" + partition(s.region) + ":" + service + ":" + s.region + ":" + s.account + ":" + resource
}

// iamPath groups a deployment's roles and policies, because IAM can list by path but not by tag.
func (s *session) iamPath() string { return "/busker/" + s.deployment + "/" }

func (s *session) iamARN(kind, name string) string {
	return "arn:" + partition(s.region) + ":iam::" + s.account + ":" + kind + s.iamPath() + name
}

// busARN looks a bus up by name, because its ARN has a generated ID. It returns "" if
// there's no such bus.
func (s *session) busARN(ctx context.Context, name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if arn := s.busARNs[name]; arn != "" {
		return arn, nil
	}
	arn, err := findBus(ctx, s.buses, s.account, name)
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

const ownerTag = "busker:deployment"

// tags adds the ownership tag to a resource's labels.
func (s *session) tags(labels map[string]string) map[string]string {
	out := map[string]string{ownerTag: s.deployment}
	maps.Copy(out, labels)
	return out
}

// labels checks a resource belongs to this deployment and returns its other tags. Tags
// starting aws: are AWS's own and can't be changed.
func (s *session) labels(kind, name string, tags map[string]string) (map[string]string, error) {
	if tags[ownerTag] != s.deployment {
		return nil, reconcile.ErrNotOurs{Kind: kind, Name: name}
	}
	out := map[string]string{}
	for k, v := range tags {
		if k != ownerTag && !strings.HasPrefix(k, "aws:") {
			out[k] = v
		}
	}
	return out, nil
}

// changedTags works out what to set and what to remove.
func changedTags(live, want map[string]string) (set map[string]string, remove []string) {
	set = map[string]string{}
	for k, v := range want {
		if have, ok := live[k]; !ok || have != v {
			set[k] = v
		}
	}
	for _, k := range slices.Sorted(maps.Keys(live)) {
		if _, ok := want[k]; !ok {
			remove = append(remove, k)
		}
	}
	return set, remove
}

// each calls fn on every item, eight at a time, and keeps the order. A nil result is left
// out, which is how a List skips something deleted since it was listed.
func each[T any](ctx context.Context, items []T, fn func(context.Context, T) (*busker.Resource, error)) ([]busker.Resource, error) {
	found, errs := make([]*busker.Resource, len(items)), make([]error, len(items))
	slots := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, item := range items {
		slots <- struct{}{}
		wg.Go(func() {
			found[i], errs[i] = fn(ctx, item)
			<-slots
		})
	}
	wg.Wait()
	var out []busker.Resource
	for i, r := range found {
		if errs[i] != nil {
			return nil, errs[i]
		}
		if r != nil {
			out = append(out, *r)
		}
	}
	return out, nil
}

// retry repeats do while again says its error will pass, for at most limit.
func retry(ctx context.Context, limit time.Duration, again func(error) bool, do func() error) error {
	deadline := time.Now().Add(limit)
	for wait := 500 * time.Millisecond; ; wait = min(wait*2, 5*time.Second) {
		err := do()
		if err == nil || !again(err) || time.Now().Add(wait).After(deadline) {
			return err
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// isCode reports whether AWS returned one of these error codes.
func isCode(err error, codes ...string) bool {
	var api smithy.APIError
	return errors.As(err, &api) && slices.Contains(codes, api.ErrorCode())
}

// gone turns "it doesn't exist" into success, for deletes.
func gone(err error) error {
	if isCode(err, "ResourceNotFoundException", "NoSuchEntity", "NoSuchEntityException", "QueueDoesNotExist", "AWS.SimpleQueueService.NonExistentQueue") {
		return nil
	}
	return err
}
