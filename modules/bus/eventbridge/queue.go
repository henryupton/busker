package eventbridge

import (
	"context"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/henryupton/busker"
)

// queueHandler manages dead-letter queues.
type queueHandler struct{ *session }

const deadLetterRetention = "1209600" // 14 days, the longest SQS allows

func (h queueHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	var found []string
	pages := sqs.NewListQueuesPaginator(h.queues, &sqs.ListQueuesInput{QueueNamePrefix: aws.String(busker.Prefix(deployment)), MaxResults: aws.Int32(1000)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		found = append(found, page.QueueUrls...)
	}
	return each(ctx, found, h.describe)
}

func (h queueHandler) describe(ctx context.Context, url string) (*busker.Resource, error) {
	tags, err := h.queues.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: &url})
	if err != nil {
		return nil, gone(err)
	}
	labels, err := h.labels("queue", lastPart(url), tags.Tags)
	if err != nil {
		return nil, err
	}
	out, err := h.queues.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: &url, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameAll}})
	if err != nil {
		return nil, gone(err)
	}
	r := resource("queue", lastPart(url), queueSpec{
		FIFO: out.Attributes["FifoQueue"] == "true", Labels: labels,
		Drift: drift(map[string]bool{"retention": out.Attributes["MessageRetentionPeriod"] == deadLetterRetention}),
	})
	for _, name := range []string{"ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"} {
		if n, err := strconv.Atoi(out.Attributes[name]); err != nil || n > 0 {
			r.HoldsData = true
		}
	}
	return &r, nil
}

func (h queueHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := specOf[queueSpec](desired)
	if err != nil {
		return err
	}
	attributes := map[string]string{"MessageRetentionPeriod": deadLetterRetention}
	if spec.FIFO {
		attributes["FifoQueue"] = "true"
	}
	// SQS won't reuse a name until a minute after the old queue was deleted.
	return retry(ctx, 75*time.Second, func(err error) bool {
		return isCode(err, "QueueDeletedRecently", "AWS.SimpleQueueService.QueueDeletedRecently")
	}, func() error {
		_, err := h.queues.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &desired.Name, Attributes: attributes, Tags: h.tags(spec.Labels)})
		return err
	})
}

func (h queueHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := specOf[queueSpec](live)
	if err != nil {
		return err
	}
	want, err := specOf[queueSpec](desired)
	if err != nil {
		return err
	}
	url, err := h.url(ctx, desired.Name)
	if err != nil {
		return err
	}
	if was.Drift != "" {
		if _, err := h.queues.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: url, Attributes: map[string]string{"MessageRetentionPeriod": deadLetterRetention}}); err != nil {
			return err
		}
	}
	set, remove := changedTags(was.Labels, want.Labels)
	if len(set) > 0 {
		if _, err := h.queues.TagQueue(ctx, &sqs.TagQueueInput{QueueUrl: url, Tags: set}); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		_, err := h.queues.UntagQueue(ctx, &sqs.UntagQueueInput{QueueUrl: url, TagKeys: remove})
		return err
	}
	return nil
}

func (h queueHandler) Delete(ctx context.Context, live busker.Resource) error {
	url, err := h.url(ctx, live.Name)
	if err != nil {
		return gone(err)
	}
	_, err = h.queues.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: url})
	return gone(err)
}

func (h queueHandler) url(ctx context.Context, name string) (*string, error) {
	out, err := h.queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	if err != nil {
		return nil, err
	}
	return out.QueueUrl, nil
}
