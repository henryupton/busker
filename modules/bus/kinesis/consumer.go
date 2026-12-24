package kinesis

import (
	"context"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// consumerHandler manages stream consumers. Each gives one subscription its own copy of a
// stream's events, so a slow one can't use up what the others need.
type consumerHandler struct{ *session }

func (h consumerHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	streams, err := h.streamNames(ctx)
	if err != nil {
		return nil, err
	}
	var out []busker.Resource
	for _, stream := range streams {
		found, err := h.on(ctx, stream)
		if err != nil {
			return nil, err
		}
		resources, err := kit.Each(ctx, found, func(ctx context.Context, c types.Consumer) (*busker.Resource, error) {
			name := pairName(deployment, *c.ConsumerName, stream)
			labels, err := h.labelsOf(ctx, "consumer", name, *c.ConsumerARN)
			if err != nil {
				return nil, awskit.Gone(err)
			}
			r := kit.Resource("consumer", name, consumerSpec{Stream: stream, Consumer: *c.ConsumerName, Labels: labels})
			return &r, nil
		})
		if err != nil {
			return nil, err
		}
		out = append(out, resources...)
	}
	return out, nil
}

// on lists a deployment's consumers on one stream. Other people can add their own.
func (h consumerHandler) on(ctx context.Context, stream string) ([]types.Consumer, error) {
	arn := h.streamARN(stream)
	var out []types.Consumer
	pages := kinesis.NewListStreamConsumersPaginator(h.streams, &kinesis.ListStreamConsumersInput{StreamARN: &arn})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, awskit.Gone(err)
		}
		for _, c := range page.Consumers {
			if strings.HasPrefix(*c.ConsumerName, busker.Prefix(h.Deployment)) && c.ConsumerStatus != types.ConsumerStatusDeleting {
				out = append(out, c)
			}
		}
	}
	return out, nil
}

// find returns "" if there's no such consumer. Its ARN ends in the time it was made.
func (h consumerHandler) find(ctx context.Context, stream, consumer string) (string, error) {
	found, err := h.on(ctx, stream)
	for _, c := range found {
		if *c.ConsumerName == consumer {
			return *c.ConsumerARN, nil
		}
	}
	return "", err
}

func (h consumerHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[consumerSpec](desired)
	if err != nil {
		return err
	}
	stream := h.streamARN(spec.Stream)
	var arn string
	// AWS won't reuse a name until the old consumer has finished being deleted.
	if err := kit.Retry(ctx, time.Minute, func(err error) bool { return awskit.IsCode(err, "ResourceInUseException") }, func() error {
		out, err := h.streams.RegisterStreamConsumer(ctx, &kinesis.RegisterStreamConsumerInput{StreamARN: &stream, ConsumerName: &spec.Consumer, Tags: h.Tags(spec.Labels)})
		if err == nil {
			arn = *out.Consumer.ConsumerARN
		}
		return err
	}); err != nil {
		return err
	}
	return kit.Until(ctx, streamTimeout, func() (bool, error) {
		out, err := h.streams.DescribeStreamConsumer(ctx, &kinesis.DescribeStreamConsumerInput{ConsumerARN: &arn})
		if err != nil {
			return false, err
		}
		return out.ConsumerDescription.ConsumerStatus == types.ConsumerStatusActive, nil
	})
}

func (h consumerHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[consumerSpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[consumerSpec](desired)
	if err != nil {
		return err
	}
	arn, err := h.find(ctx, want.Stream, want.Consumer)
	if err != nil {
		return err
	}
	return h.relabel(ctx, arn, was.Labels, want.Labels)
}

func (h consumerHandler) Delete(ctx context.Context, live busker.Resource) error {
	spec, err := kit.SpecOf[consumerSpec](live)
	if err != nil {
		return err
	}
	stream := h.streamARN(spec.Stream)
	_, err = h.streams.DeregisterStreamConsumer(ctx, &kinesis.DeregisterStreamConsumerInput{StreamARN: &stream, ConsumerName: &spec.Consumer})
	return awskit.Gone(err)
}
