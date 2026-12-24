package eventbridge

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2"
	"github.com/aws/aws-sdk-go-v2/service/eventbridgev2/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

type busHandler struct{ *session }

func (h busHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	prefix := busker.Prefix(deployment)
	var found []types.EventBusSummary
	pages := eventbridgev2.NewListEventBusesPaginator(h.buses, &eventbridgev2.ListEventBusesInput{NamePrefix: &prefix})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, b := range page.EventBuses {
			if aws.ToString(b.EventBusAccountId) == h.Account { // the list includes buses shared with us
				found = append(found, b)
			}
		}
	}
	return kit.Each(ctx, found, h.describe)
}

func (h busHandler) describe(ctx context.Context, b types.EventBusSummary) (*busker.Resource, error) {
	tags, err := h.buses.ListTagsForResource(ctx, &eventbridgev2.ListTagsForResourceInput{ResourceArn: b.EventBusArn})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	labels, err := h.Labels("bus", *b.Name, tags.Tags)
	if err != nil {
		return nil, err
	}
	switch b.State {
	case types.BusStateDeleting:
		return nil, h.waitGone(ctx, *b.EventBusArn)
	case types.BusStateCreateFailed:
		return nil, fmt.Errorf("bus %q failed to create, so delete it and try again: %s", *b.Name, aws.ToString(b.StateReason))
	}
	bus, err := h.buses.DescribeEventBus(ctx, &eventbridgev2.DescribeEventBusInput{EventBusArn: b.EventBusArn})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	doc, err := h.policy(ctx, *b.EventBusArn)
	if err != nil {
		return nil, err
	}
	spec := busSpec{Labels: labels, Publishers: map[string][]string{}}
	if bus.StorageConfiguration != nil {
		spec.RetentionDays = int(aws.ToInt32(bus.StorageConfiguration.RetentionPeriodInDays))
	}
	for _, s := range awskit.ReadDocument(doc) {
		spec.Publishers[s.Principal["AWS"]] = sourcesIn(s)
	}
	spec.Drift = kit.Drift(map[string]bool{"policy": doc == "" || awskit.SameJSON(doc, busDocument(*b.EventBusArn, spec.Publishers))})
	r := kit.Resource("bus", *b.Name, spec)
	r.HoldsData = true
	return &r, nil
}

// policy returns the bus's resource policy, or "" if it has none.
func (h busHandler) policy(ctx context.Context, arn string) (string, error) {
	out, err := h.buses.GetResourcePolicy(ctx, &eventbridgev2.GetResourcePolicyInput{ResourceArn: &arn})
	if err != nil {
		return "", awskit.Gone(err)
	}
	return aws.ToString(out.PolicyDocument), nil
}

func (h busHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[busSpec](desired)
	if err != nil {
		return err
	}
	out, err := h.buses.CreateEventBus(ctx, &eventbridgev2.CreateEventBusInput{
		Name: &desired.Name, StorageConfiguration: storage(spec), Tags: h.Tags(spec.Labels),
	})
	if err != nil {
		return err
	}
	if err := h.waitActive(ctx, *out.EventBusArn); err != nil {
		return err
	}
	return h.putPolicy(ctx, *out.EventBusArn, spec.Publishers)
}

func (h busHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[busSpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[busSpec](desired)
	if err != nil {
		return err
	}
	arn, err := h.busARN(ctx, desired.Name)
	if err != nil {
		return err
	}
	if was.RetentionDays != want.RetentionDays {
		if _, err := h.buses.UpdateEventBus(ctx, &eventbridgev2.UpdateEventBusInput{EventBusArn: &arn, StorageConfiguration: storage(want)}); err != nil {
			return err
		}
		if err := h.waitActive(ctx, arn); err != nil {
			return err
		}
	}
	if err := h.putPolicy(ctx, arn, want.Publishers); err != nil {
		return err
	}
	return h.retag(ctx, arn, was.Labels, want.Labels)
}

func (h busHandler) Delete(ctx context.Context, live busker.Resource) error {
	arn, err := h.busARN(ctx, live.Name)
	if err != nil || arn == "" {
		return err
	}
	if _, err := h.buses.DeleteEventBus(ctx, &eventbridgev2.DeleteEventBusInput{EventBusArn: &arn}); awskit.Gone(err) != nil {
		return err
	}
	return h.waitGone(ctx, arn)
}

func storage(spec busSpec) *types.StorageConfiguration {
	return &types.StorageConfiguration{RetentionPeriodInDays: aws.Int32(int32(spec.RetentionDays))}
}

func (h busHandler) putPolicy(ctx context.Context, arn string, publishers map[string][]string) error {
	if len(publishers) == 0 {
		_, err := h.buses.DeleteResourcePolicy(ctx, &eventbridgev2.DeleteResourcePolicyInput{ResourceArn: &arn})
		return awskit.Gone(err)
	}
	_, err := h.buses.PutResourcePolicy(ctx, &eventbridgev2.PutResourcePolicyInput{ResourceArn: &arn, PolicyDocument: aws.String(busDocument(arn, publishers))})
	return err
}

// retag works for anything the new EventBridge API can tag.
func (s *session) retag(ctx context.Context, arn string, live, want map[string]string) error {
	set, remove := awskit.ChangedTags(live, want)
	if len(set) > 0 {
		if _, err := s.buses.TagResource(ctx, &eventbridgev2.TagResourceInput{ResourceArn: &arn, Tags: set}); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		_, err := s.buses.UntagResource(ctx, &eventbridgev2.UntagResourceInput{ResourceArn: &arn, TagKeys: remove})
		return err
	}
	return nil
}

const busTimeout = 5 * time.Minute

func (h busHandler) waitActive(ctx context.Context, arn string) error {
	return h.wait(ctx, arn, func(bus *eventbridgev2.DescribeEventBusOutput) (bool, error) {
		if bus == nil {
			return false, nil // just created, and not visible yet
		}
		if slices.Contains([]types.BusState{types.BusStateCreateFailed, types.BusStateUpdateFailed}, bus.State) {
			return false, fmt.Errorf("%s: %s", bus.State, aws.ToString(bus.StateReason))
		}
		return bus.State == types.BusStateActive, nil
	})
}

func (h busHandler) waitGone(ctx context.Context, arn string) error {
	return h.wait(ctx, arn, func(bus *eventbridgev2.DescribeEventBusOutput) (bool, error) {
		if bus != nil && bus.State == types.BusStateDeleteFailed {
			return false, fmt.Errorf("%s: %s", bus.State, aws.ToString(bus.StateReason))
		}
		return bus == nil, nil
	})
}

var errNotYet = errors.New("still waiting for the bus")

// wait polls the bus until done. done gets nil if the bus doesn't exist.
func (h busHandler) wait(ctx context.Context, arn string, done func(*eventbridgev2.DescribeEventBusOutput) (bool, error)) error {
	return kit.Retry(ctx, busTimeout, func(err error) bool { return errors.Is(err, errNotYet) }, func() error {
		bus, err := h.buses.DescribeEventBus(ctx, &eventbridgev2.DescribeEventBusInput{EventBusArn: &arn})
		if awskit.Gone(err) != nil {
			return err
		}
		if err != nil {
			bus = nil
		}
		ok, err := done(bus)
		if err != nil {
			return err
		}
		if !ok {
			return errNotYet
		}
		return nil
	})
}
