package eventbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	classic "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/internal/pause"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

type subscriberHandler struct{ *session }

func (h subscriberHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	bus, err := h.busARN(ctx, busker.Name(deployment, 256, "bus"))
	if err != nil || bus == "" {
		return nil, err
	}
	var found []types.SubscriberSummary
	pages := eventbridgev2.NewListSubscribersPaginator(h.buses, &eventbridgev2.ListSubscribersInput{EventBusArn: &bus, NamePrefix: aws.String(busker.Prefix(deployment))})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, awskit.Gone(err)
		}
		found = append(found, page.Subscribers...)
	}
	return kit.Each(ctx, found, h.describe)
}

func (h subscriberHandler) describe(ctx context.Context, s types.SubscriberSummary) (*busker.Resource, error) {
	tags, err := h.buses.ListTagsForResource(ctx, &eventbridgev2.ListTagsForResourceInput{ResourceArn: s.SubscriberArn})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	labels, err := h.Labels("subscriber", *s.Name, tags.Tags)
	if err != nil {
		return nil, err
	}
	out, err := h.buses.DescribeSubscriber(ctx, &eventbridgev2.DescribeSubscriberInput{SubscriberArn: s.SubscriberArn})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	spec := h.parse(settingsOf(out), nameInARN(aws.ToString(out.EventBusArn)))
	spec.Labels = labels
	r := kit.Resource("subscriber", *s.Name, spec)
	return &r, nil
}

// settings is what a create, an update and a describe all have in common.
type settings struct {
	Type      types.OrderingType
	State     types.SubscriberState
	Target    string
	Role      string
	SQS       *types.SqsParameters
	Batch     *types.BatchConfiguration
	Filter    *types.FilterConfiguration
	Failure   *types.OnFailureConfiguration
	Retry     *types.RetryPolicy
	Transform *types.Transformer
}

func settingsOf(d *eventbridgev2.DescribeSubscriberOutput) settings {
	out := settings{Type: d.Type, State: d.State, Batch: d.BatchConfiguration, Filter: d.FilterConfiguration, Failure: d.OnFailureConfiguration, Retry: d.RetryPolicy, Transform: d.Transformer}
	if in := d.InvokeConfiguration; in != nil {
		out.Target, out.Role, out.SQS = aws.ToString(in.TargetArn), aws.ToString(in.RoleArn), in.SqsParameters
	}
	return out
}

const maxEventAge = 86400 // the most AWS allows, so that attempts is the limit that counts

// settings turns a spec into what AWS wants. target is the target's ARN, which for an API
// destination holds a generated ID.
func (h subscriberHandler) settings(spec subscriberSpec, target string) (settings, error) {
	metadata, data, err := filters(spec.Source, spec.Types)
	if err != nil {
		return settings{}, err
	}
	out := settings{
		Type: types.OrderingTypeUnordered, State: types.SubscriberStateRunning, Target: target, Role: h.IAMARN("role", spec.Role),
		Batch: &types.BatchConfiguration{MaxBatchSize: aws.Int32(1)}, // more than one and the body becomes a list
		Filter: &types.FilterConfiguration{Filters: []types.Filter{
			{Scope: types.FilterScopeMetadata, Pattern: &metadata}, {Scope: types.FilterScopeData, Pattern: &data},
		}},
		Failure:   &types.OnFailureConfiguration{Arn: aws.String(h.ARN("sqs", spec.DeadLetter))},
		Retry:     &types.RetryPolicy{MaxRetryAttempts: aws.Int32(int32(spec.Attempts - 1)), MaxEventAgeInSeconds: aws.Int32(maxEventAge)},
		Transform: &types.Transformer{Type: types.TransformerTypeRaw},
	}
	if spec.Ordered {
		out.Type = types.OrderingTypeFifo
	}
	if strings.HasSuffix(target, ".fifo") {
		out.SQS = &types.SqsParameters{
			MessageGroupId:         aws.String("{% $events.SystemMetadata.EventGroupId %}"),
			MessageDeduplicationId: aws.String(`{% $events.SystemMetadata."aws:EventId" %}`),
		}
	}
	if spec.Transform != "" {
		out.Transform = &types.Transformer{Type: types.TransformerTypeJsonata, JsonataConfiguration: &types.JsonataConfiguration{Expression: &spec.Transform}}
	}
	return out, nil
}

// parse undoes settings. Anything busker doesn't let people choose goes in Drift.
func (h subscriberHandler) parse(live settings, bus string) subscriberSpec {
	spec := subscriberSpec{Bus: bus, Ordered: live.Type == types.OrderingTypeFifo, Port: "aws-sqs", Target: live.Target, Role: awskit.LastPart(live.Role)}
	if strings.Contains(live.Target, ":api-destination/") {
		spec.Port, spec.Target = "http", nameInARN(live.Target)
	}
	if live.Retry != nil {
		spec.Attempts = int(aws.ToInt32(live.Retry.MaxRetryAttempts)) + 1
	}
	if live.Failure != nil {
		spec.DeadLetter = awskit.ARNField(aws.ToString(live.Failure.Arn), 5)
	}
	if t := live.Transform; t != nil && t.JsonataConfiguration != nil {
		spec.Transform = aws.ToString(t.JsonataConfiguration.Expression)
	}
	var metadata map[string][]string
	if json.Unmarshal([]byte(pattern(live.Filter, types.FilterScopeMetadata)), &metadata) == nil {
		spec.Types = metadata["ce-type"]
		if s := metadata["ce-source"]; len(s) == 1 {
			spec.Source = s[0]
		}
	}

	want, err := h.settings(spec, live.Target)
	spec.Drift = kit.Drift(map[string]bool{
		"batching":         err == nil && live.Batch != nil && aws.ToInt32(live.Batch.MaxBatchSize) == 1 && aws.ToInt32(live.Batch.MaxBatchWindowInSeconds) == 0,
		"filter":           err == nil && sameFilter(live.Filter, want.Filter),
		"queue parameters": err == nil && sameParameters(live.SQS, want.SQS),
		"retry window":     live.Retry != nil && aws.ToInt32(live.Retry.MaxEventAgeInSeconds) == maxEventAge,
		"state":            live.State == types.SubscriberStateRunning,
		"transformer":      live.Transform == nil || live.Transform.Type != types.TransformerTypeWithMetadata,
	})
	return spec
}

func pattern(f *types.FilterConfiguration, scope types.FilterScope) string {
	if f != nil {
		for _, filter := range f.Filters {
			if filter.Scope == scope {
				return aws.ToString(filter.Pattern)
			}
		}
	}
	return ""
}

func sameFilter(live, want *types.FilterConfiguration) bool {
	if live == nil || len(live.Filters) != len(want.Filters) {
		return false
	}
	return !slices.ContainsFunc(want.Filters, func(f types.Filter) bool { return !awskit.SameJSON(pattern(live, f.Scope), *f.Pattern) })
}

func sameParameters(live, want *types.SqsParameters) bool {
	if live == nil {
		live = &types.SqsParameters{}
	}
	if want == nil {
		want = &types.SqsParameters{}
	}
	return aws.ToString(live.MessageGroupId) == aws.ToString(want.MessageGroupId) &&
		aws.ToString(live.MessageDeduplicationId) == aws.ToString(want.MessageDeduplicationId) &&
		aws.ToString(live.DelaySeconds) == "" && len(live.MessageAttributes) == 0
}

func (h subscriberHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, set, err := h.resolve(ctx, desired)
	if err != nil {
		return err
	}
	bus, err := h.busARN(ctx, spec.Bus)
	if err != nil {
		return err
	}
	if err := pause.For(ctx, time.Until(h.roleReady)); err != nil {
		return err
	}
	return h.alone(ctx, func() error {
		_, err := h.buses.CreateSubscriber(ctx, &eventbridgev2.CreateSubscriberInput{
			Name: &desired.Name, EventBusArn: &bus, Type: set.Type, State: set.State, StartingPosition: types.StartingPositionLatest,
			InvokeConfiguration: &types.InvokeConfiguration{TargetArn: &set.Target, RoleArn: &set.Role, SqsParameters: set.SQS},
			BatchConfiguration:  set.Batch, FilterConfiguration: set.Filter, OnFailureConfiguration: set.Failure, RetryPolicy: set.Retry, Transformer: set.Transform,
			Tags: h.Tags(spec.Labels),
		})
		return err
	})
}

// Update sends every block whole, because AWS resets whatever a block leaves out.
func (h subscriberHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[subscriberSpec](live)
	if err != nil {
		return err
	}
	spec, set, err := h.resolve(ctx, desired)
	if err != nil {
		return err
	}
	arn, err := h.subscriberARN(ctx, spec.Bus, desired.Name)
	if err != nil {
		return err
	}
	if err := h.alone(ctx, func() error {
		_, err := h.buses.UpdateSubscriber(ctx, &eventbridgev2.UpdateSubscriberInput{
			SubscriberArn: &arn, State: set.State,
			InvokeConfiguration: &types.UpdateInvokeConfiguration{RoleArn: &set.Role, SqsParameters: set.SQS},
			BatchConfiguration:  set.Batch, FilterConfiguration: set.Filter, OnFailureConfiguration: set.Failure, RetryPolicy: set.Retry, Transformer: set.Transform,
		})
		return err
	}); err != nil {
		return err
	}
	return h.retag(ctx, arn, was.Labels, spec.Labels)
}

// drainTime lets deliveries that have already started finish.
const drainTime = 5 * time.Second

func (h subscriberHandler) Delete(ctx context.Context, live busker.Resource) error {
	spec, err := kit.SpecOf[subscriberSpec](live)
	if err != nil {
		return err
	}
	arn, err := h.subscriberARN(ctx, spec.Bus, live.Name)
	if err != nil || arn == "" {
		return err
	}
	if !h.drained {
		h.drained = true
		if err := pause.For(ctx, drainTime); err != nil {
			return err
		}
	}
	return h.alone(ctx, func() error {
		_, err := h.buses.DeleteSubscriber(ctx, &eventbridgev2.DeleteSubscriberInput{SubscriberArn: &arn})
		return awskit.Gone(err)
	})
}

// alone retries while someone else is changing a subscriber on the same bus. AWS allows
// one create or delete at a time.
func (h subscriberHandler) alone(ctx context.Context, do func() error) error {
	return kit.Retry(ctx, time.Minute, func(err error) bool { return awskit.IsCode(err, "ConcurrentModificationException") }, do)
}

func (h subscriberHandler) resolve(ctx context.Context, r busker.Resource) (subscriberSpec, settings, error) {
	spec, err := kit.SpecOf[subscriberSpec](r)
	if err != nil {
		return spec, settings{}, err
	}
	target := spec.Target
	if spec.Port == "http" {
		out, err := h.classic.DescribeApiDestination(ctx, &classic.DescribeApiDestinationInput{Name: &spec.Target})
		if err != nil {
			return spec, settings{}, fmt.Errorf("find API destination %s: %w", spec.Target, err)
		}
		target = *out.ApiDestinationArn
	}
	set, err := h.settings(spec, target)
	return spec, set, err
}

// subscriberARN returns "" if there's no such subscriber.
func (h subscriberHandler) subscriberARN(ctx context.Context, bus, name string) (string, error) {
	arn, err := h.busARN(ctx, bus)
	if err != nil || arn == "" {
		return "", err
	}
	pages := eventbridgev2.NewListSubscribersPaginator(h.buses, &eventbridgev2.ListSubscribersInput{EventBusArn: &arn, NamePrefix: &name})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return "", err
		}
		for _, s := range page.Subscribers {
			if aws.ToString(s.Name) == name {
				return *s.SubscriberArn, nil
			}
		}
	}
	return "", nil
}
