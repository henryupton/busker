package kinesis

import (
	"context"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// streamHandler manages the streams. Each has a policy that lets its source's role publish.
type streamHandler struct{ *session }

const streamTimeout = 5 * time.Minute

var publishActions = []string{"kinesis:PutRecord", "kinesis:PutRecords"}

func publishDocument(stream, role string) string {
	return awskit.Document(awskit.Statement{
		Sid: "Publish", Effect: "Allow", Principal: map[string]string{"AWS": role}, Action: publishActions, Resource: stream,
	})
}

func (h streamHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	found, err := h.streamNames(ctx)
	if err != nil {
		return nil, err
	}
	return kit.Each(ctx, found, h.describe)
}

func (s *session) streamNames(ctx context.Context) ([]string, error) {
	var out []string
	pages := kinesis.NewListStreamsPaginator(s.streams, &kinesis.ListStreamsInput{Limit: aws.Int32(1000)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, found := range page.StreamSummaries {
			if strings.HasPrefix(*found.StreamName, busker.Prefix(s.Deployment)) && found.StreamStatus != types.StreamStatusDeleting {
				out = append(out, *found.StreamName)
			}
		}
	}
	return out, nil
}

func (h streamHandler) describe(ctx context.Context, name string) (*busker.Resource, error) {
	arn := h.streamARN(name)
	labels, err := h.labelsOf(ctx, "stream", name, arn)
	if err != nil {
		return nil, awskit.Gone(err)
	}
	out, err := h.streams.DescribeStreamSummary(ctx, &kinesis.DescribeStreamSummaryInput{StreamARN: &arn})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	policy, err := h.policy(ctx, arn)
	if err != nil {
		return nil, err
	}
	live := out.StreamDescriptionSummary
	spec := streamSpec{RetentionDays: int(aws.ToInt32(live.RetentionPeriodHours)) / 24, Key: aws.ToString(live.KeyId), Labels: labels}
	if s := awskit.ReadDocument(policy); len(s) == 1 {
		spec.Publisher = s[0].Principal["AWS"]
	}
	spec.Drift = kit.Drift(map[string]bool{
		"mode":   live.StreamModeDetails != nil && live.StreamModeDetails.StreamMode == types.StreamModeOnDemand,
		"policy": policy == "" || awskit.SameJSON(policy, publishDocument(arn, spec.Publisher)),
	})
	r := kit.Resource("stream", name, spec)
	r.HoldsData = true
	return &r, nil
}

func (s *session) labelsOf(ctx context.Context, kind, name, arn string) (map[string]string, error) {
	out, err := s.streams.ListTagsForResource(ctx, &kinesis.ListTagsForResourceInput{ResourceARN: &arn})
	if err != nil {
		return nil, err
	}
	tags := map[string]string{}
	for _, t := range out.Tags {
		tags[*t.Key] = aws.ToString(t.Value)
	}
	return s.Labels(kind, name, tags)
}

func (s *session) relabel(ctx context.Context, arn string, live, want map[string]string) error {
	set, remove := awskit.ChangedTags(live, want)
	if len(set) > 0 {
		if _, err := s.streams.TagResource(ctx, &kinesis.TagResourceInput{ResourceARN: &arn, Tags: set}); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		_, err := s.streams.UntagResource(ctx, &kinesis.UntagResourceInput{ResourceARN: &arn, TagKeys: remove})
		return err
	}
	return nil
}

func (h streamHandler) policy(ctx context.Context, arn string) (string, error) {
	out, err := h.streams.GetResourcePolicy(ctx, &kinesis.GetResourcePolicyInput{ResourceARN: &arn})
	if err != nil {
		return "", awskit.Gone(err)
	}
	doc := aws.ToString(out.Policy)
	if len(awskit.ReadDocument(doc)) == 0 {
		return "", nil // AWS gives an empty document when there's no policy
	}
	return doc, nil
}

func (h streamHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[streamSpec](desired)
	if err != nil {
		return err
	}
	if _, err := h.streams.CreateStream(ctx, &kinesis.CreateStreamInput{
		StreamName: &desired.Name, StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand}, Tags: h.Tags(spec.Labels),
	}); err != nil {
		return err
	}
	return h.put(ctx, desired.Name, streamSpec{RetentionDays: 1}, spec) // a new stream keeps events for a day
}

func (h streamHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[streamSpec](live)
	if err != nil {
		return err
	}
	want, err := kit.SpecOf[streamSpec](desired)
	if err != nil {
		return err
	}
	if err := h.relabel(ctx, h.streamARN(desired.Name), was.Labels, want.Labels); err != nil {
		return err
	}
	return h.put(ctx, desired.Name, was, want)
}

// put makes each change that's needed. A stream takes only one at a time.
func (h streamHandler) put(ctx context.Context, name string, was, want streamSpec) error {
	arn := h.streamARN(name)
	hours := aws.Int32(int32(want.RetentionDays) * 24)
	steps := []struct {
		needed bool
		do     func() error
	}{
		{strings.Contains(was.Drift, "mode"), func() error {
			_, err := h.streams.UpdateStreamMode(ctx, &kinesis.UpdateStreamModeInput{StreamARN: &arn, StreamModeDetails: &types.StreamModeDetails{StreamMode: types.StreamModeOnDemand}})
			return err
		}},
		{was.Key != want.Key, func() error {
			_, err := h.streams.StartStreamEncryption(ctx, &kinesis.StartStreamEncryptionInput{StreamARN: &arn, EncryptionType: types.EncryptionTypeKms, KeyId: &want.Key})
			return err
		}},
		{was.RetentionDays < want.RetentionDays, func() error {
			_, err := h.streams.IncreaseStreamRetentionPeriod(ctx, &kinesis.IncreaseStreamRetentionPeriodInput{StreamARN: &arn, RetentionPeriodHours: hours})
			return err
		}},
		{was.RetentionDays > want.RetentionDays, func() error {
			_, err := h.streams.DecreaseStreamRetentionPeriod(ctx, &kinesis.DecreaseStreamRetentionPeriodInput{StreamARN: &arn, RetentionPeriodHours: hours})
			return err
		}},
		{want.Publisher == "" && (was.Publisher != "" || strings.Contains(was.Drift, "policy")), func() error {
			_, err := h.streams.DeleteResourcePolicy(ctx, &kinesis.DeleteResourcePolicyInput{ResourceARN: &arn})
			return awskit.Gone(err)
		}},
		{want.Publisher != "" && (was.Publisher != want.Publisher || strings.Contains(was.Drift, "policy")), func() error {
			_, err := h.streams.PutResourcePolicy(ctx, &kinesis.PutResourcePolicyInput{ResourceARN: &arn, Policy: aws.String(publishDocument(arn, want.Publisher))})
			return err
		}},
	}
	for _, s := range steps {
		if !s.needed {
			continue
		}
		if err := h.active(ctx, arn); err != nil {
			return err
		}
		if err := s.do(); err != nil {
			return err
		}
	}
	return h.active(ctx, arn)
}

func (h streamHandler) active(ctx context.Context, arn string) error {
	return kit.Until(ctx, streamTimeout, func() (bool, error) {
		out, err := h.streams.DescribeStreamSummary(ctx, &kinesis.DescribeStreamSummaryInput{StreamARN: &arn})
		if err != nil {
			return false, err
		}
		return out.StreamDescriptionSummary.StreamStatus == types.StreamStatusActive, nil
	})
}

// Delete fails if something other than busker still reads the stream.
func (h streamHandler) Delete(ctx context.Context, live busker.Resource) error {
	arn := h.streamARN(live.Name)
	_, err := h.streams.DeleteStream(ctx, &kinesis.DeleteStreamInput{StreamARN: &arn})
	return awskit.Gone(err)
}
