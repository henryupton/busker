package awsworker

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// logGroupHandler manages the worker's log group. Lambda would make one by itself, but it
// would keep logs forever and outlive the function.
type logGroupHandler struct{ *Worker }

const logRetention int32 = 14 // days, the same as the dead-letter queues

func (h logGroupHandler) arn() string {
	return h.ARN("logs", "log-group:"+logGroupName(h.Deployment))
}

func (h logGroupHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	name := logGroupName(deployment)
	page, err := h.logs.DescribeLogGroups(ctx, &cloudwatchlogs.DescribeLogGroupsInput{LogGroupNamePrefix: &name})
	if err != nil {
		return nil, err
	}
	for _, g := range page.LogGroups {
		if *g.LogGroupName != name {
			continue
		}
		tags, err := h.logs.ListTagsForResource(ctx, &cloudwatchlogs.ListTagsForResourceInput{ResourceArn: aws.String(h.arn())})
		if err != nil {
			return nil, awskit.Gone(err)
		}
		labels, err := h.Labels("log-group", name, tags.Tags)
		if err != nil {
			return nil, err
		}
		return []busker.Resource{kit.Resource("log-group", name, logGroupSpec{
			Labels: labels, Drift: kit.Drift(map[string]bool{"retention": aws.ToInt32(g.RetentionInDays) == logRetention}),
		})}, nil
	}
	return nil, nil
}

func (h logGroupHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[logGroupSpec](desired)
	if err != nil {
		return err
	}
	if _, err := h.logs.CreateLogGroup(ctx, &cloudwatchlogs.CreateLogGroupInput{LogGroupName: &desired.Name, Tags: h.Tags(spec.Labels)}); err != nil {
		return err
	}
	return h.keep(ctx, desired.Name)
}

func (h logGroupHandler) keep(ctx context.Context, name string) error {
	_, err := h.logs.PutRetentionPolicy(ctx, &cloudwatchlogs.PutRetentionPolicyInput{LogGroupName: &name, RetentionInDays: aws.Int32(logRetention)})
	return err
}

func (h logGroupHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[logGroupSpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[logGroupSpec](desired)
	if err != nil {
		return err
	}
	set, remove := awskit.ChangedTags(was.Labels, want.Labels)
	if len(set) > 0 {
		if _, err := h.logs.TagResource(ctx, &cloudwatchlogs.TagResourceInput{ResourceArn: aws.String(h.arn()), Tags: set}); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		if _, err := h.logs.UntagResource(ctx, &cloudwatchlogs.UntagResourceInput{ResourceArn: aws.String(h.arn()), TagKeys: remove}); err != nil {
			return err
		}
	}
	return h.keep(ctx, desired.Name)
}

func (h logGroupHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.logs.DeleteLogGroup(ctx, &cloudwatchlogs.DeleteLogGroupInput{LogGroupName: &live.Name})
	return awskit.Gone(err)
}
