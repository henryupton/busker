package awskit

import (
	"context"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/kit"
)

// QueueHandler manages dead-letter queues.
type QueueHandler struct {
	Scope
	SQS *sqs.Client
}

type QueueSpec struct {
	FIFO   bool              `json:"fifo"`
	Labels map[string]string `json:"labels"`
	Drift  string            `json:"drift"`
}

// DeadLetterName is a subscription's dead-letter queue, unless the bus needs a FIFO one.
func DeadLetterName(deployment, route string) string {
	return busker.Name(deployment, 75, route, "dead")
}

const deadLetterRetention = "1209600" // 14 days, the longest SQS allows

func (h QueueHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	var found []string
	pages := sqs.NewListQueuesPaginator(h.SQS, &sqs.ListQueuesInput{QueueNamePrefix: aws.String(busker.Prefix(deployment)), MaxResults: aws.Int32(1000)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		found = append(found, page.QueueUrls...)
	}
	return kit.Each(ctx, found, h.describe)
}

func (h QueueHandler) describe(ctx context.Context, url string) (*busker.Resource, error) {
	tags, err := h.SQS.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: &url})
	if err != nil {
		return nil, Gone(err)
	}
	labels, err := h.Labels("queue", LastPart(url), tags.Tags)
	if err != nil {
		return nil, err
	}
	out, err := h.SQS.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: &url, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameAll}})
	if err != nil {
		return nil, Gone(err)
	}
	r := kit.Resource("queue", LastPart(url), QueueSpec{
		FIFO: out.Attributes["FifoQueue"] == "true", Labels: labels,
		Drift: kit.Drift(map[string]bool{"retention": out.Attributes["MessageRetentionPeriod"] == deadLetterRetention}),
	})
	for _, name := range []string{"ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"} {
		if n, err := strconv.Atoi(out.Attributes[name]); err != nil || n > 0 {
			r.HoldsData = true
		}
	}
	return &r, nil
}

func (h QueueHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[QueueSpec](desired)
	if err != nil {
		return err
	}
	attributes := map[string]string{"MessageRetentionPeriod": deadLetterRetention}
	if spec.FIFO {
		attributes["FifoQueue"] = "true"
	}
	// SQS won't reuse a name until a minute after the old queue was deleted.
	return kit.Retry(ctx, 75*time.Second, func(err error) bool {
		return IsCode(err, "QueueDeletedRecently", "AWS.SimpleQueueService.QueueDeletedRecently")
	}, func() error {
		_, err := h.SQS.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &desired.Name, Attributes: attributes, Tags: h.Tags(spec.Labels)})
		return err
	})
}

func (h QueueHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[QueueSpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[QueueSpec](desired)
	if err != nil {
		return err
	}
	url, err := h.URL(ctx, desired.Name)
	if err != nil {
		return err
	}
	if was.Drift != "" {
		if _, err := h.SQS.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: url, Attributes: map[string]string{"MessageRetentionPeriod": deadLetterRetention}}); err != nil {
			return err
		}
	}
	set, remove := ChangedTags(was.Labels, want.Labels)
	if len(set) > 0 {
		if _, err := h.SQS.TagQueue(ctx, &sqs.TagQueueInput{QueueUrl: url, Tags: set}); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		_, err := h.SQS.UntagQueue(ctx, &sqs.UntagQueueInput{QueueUrl: url, TagKeys: remove})
		return err
	}
	return nil
}

func (h QueueHandler) Delete(ctx context.Context, live busker.Resource) error {
	url, err := h.URL(ctx, live.Name)
	if err != nil {
		return Gone(err)
	}
	_, err = h.SQS.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: url})
	return Gone(err)
}

// URL looks up any queue in the account by its name.
func (h QueueHandler) URL(ctx context.Context, name string) (*string, error) {
	out, err := h.SQS.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	if err != nil {
		return nil, err
	}
	return out.QueueUrl, nil
}
