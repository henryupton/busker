package kinesis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// mappingHandler manages the event source mappings, which are what make Lambda read a
// consumer and call the worker with what it finds.
type mappingHandler struct{ *session }

const batchSize = 100

func (h mappingHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	found, err := h.all(ctx)
	if err != nil {
		return nil, err
	}
	consumers := map[string][]string{} // live ones, by stream
	var out []busker.Resource
	for _, m := range found {
		stream, _ := namesIn(*m.EventSourceArn)
		if consumers[stream] == nil {
			live, err := consumerHandler{h.session}.on(ctx, stream)
			if err != nil {
				return nil, err
			}
			consumers[stream] = []string{}
			for _, c := range live {
				consumers[stream] = append(consumers[stream], *c.ConsumerARN)
			}
		}
		out = append(out, h.describe(m, slices.Contains(consumers[stream], *m.EventSourceArn)))
	}
	return out, nil
}

// all lists the worker's mappings to busker's own streams. The function is busker's, so
// they are too, and there's no need to read each one's tags.
func (h mappingHandler) all(ctx context.Context) ([]types.EventSourceMappingConfiguration, error) {
	var out []types.EventSourceMappingConfiguration
	pages := lambda.NewListEventSourceMappingsPaginator(h.lambda, &lambda.ListEventSourceMappingsInput{FunctionName: aws.String(functionName(h.Deployment))})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, awskit.Gone(err)
		}
		for _, m := range page.EventSourceMappings {
			stream, consumer := namesIn(aws.ToString(m.EventSourceArn))
			if strings.HasPrefix(stream, busker.Prefix(h.Deployment)) && consumer != "" && aws.ToString(m.State) != "Deleting" {
				out = append(out, m)
			}
		}
	}
	return out, nil
}

// namesIn reads a consumer's ARN, which looks like
// arn:aws:kinesis:<region>:<account>:stream/<stream>/consumer/<consumer>:<when it was made>.
func namesIn(consumerARN string) (stream, consumer string) {
	parts := strings.Split(awskit.ARNField(consumerARN, 5), "/")
	if len(parts) != 4 {
		return "", ""
	}
	consumer, _, _ = strings.Cut(parts[3], ":")
	return parts[1], consumer
}

// describe is told if the consumer still exists. One that's been deleted and made again has
// a new ARN, and the mapping would go on reading the old one.
func (h mappingHandler) describe(m types.EventSourceMappingConfiguration, consumerExists bool) busker.Resource {
	stream, consumer := namesIn(*m.EventSourceArn)
	spec := mappingSpec{Stream: stream, Consumer: consumer}
	pattern := ""
	if m.FilterCriteria != nil && len(m.FilterCriteria.Filters) == 1 {
		pattern = aws.ToString(m.FilterCriteria.Filters[0].Pattern)
		var f struct {
			Data struct{ Source, Type []string }
		}
		if json.Unmarshal([]byte(pattern), &f) == nil && len(f.Data.Source) == 1 {
			spec.Source, spec.Types = f.Data.Source[0], f.Data.Type
		}
	}
	spec.Drift = kit.Drift(map[string]bool{
		"consumer": consumerExists,
		"state":    !slices.Contains([]string{"Disabled", "Disabling"}, aws.ToString(m.State)),
		"filter":   awskit.SameJSON(pattern, filter(spec.Source, spec.Types)),
		"batching": aws.ToInt32(m.BatchSize) == batchSize && aws.ToInt32(m.MaximumBatchingWindowInSeconds) == 0 && aws.ToInt32(m.ParallelizationFactor) == 1,
		"retries":  aws.ToInt32(m.MaximumRetryAttempts) == -1 && aws.ToInt32(m.MaximumRecordAgeInSeconds) == -1,
		"response": slices.Equal(m.FunctionResponseTypes, responseTypes),
	})
	return kit.Resource("mapping", pairName(h.Deployment, consumer, stream), spec)
}

// responseTypes lets the worker say which event to carry on from.
var responseTypes = []types.FunctionResponseType{types.FunctionResponseTypeReportBatchItemFailures}

func criteria(spec mappingSpec) *types.FilterCriteria {
	return &types.FilterCriteria{Filters: []types.Filter{{Pattern: aws.String(filter(spec.Source, spec.Types))}}}
}

func (h mappingHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[mappingSpec](desired)
	if err != nil {
		return err
	}
	arn, err := consumerHandler{h.session}.find(ctx, spec.Stream, spec.Consumer)
	if err != nil {
		return err
	}
	// Lambda checks that the role can read the stream, and a new role takes time to work.
	return kit.Retry(ctx, time.Minute, func(err error) bool {
		return awskit.IsCode(err, "InvalidParameterValueException") && strings.Contains(err.Error(), "role")
	}, func() error {
		_, err := h.lambda.CreateEventSourceMapping(ctx, &lambda.CreateEventSourceMappingInput{
			FunctionName: aws.String(functionName(h.Deployment)), EventSourceArn: &arn, Tags: h.Tags(nil),
			// LATEST can miss events that are published while the mapping is being set up.
			StartingPosition: types.EventSourcePositionAtTimestamp, StartingPositionTimestamp: &h.started,
			FilterCriteria: criteria(spec), FunctionResponseTypes: responseTypes, BatchSize: aws.Int32(batchSize),
		})
		return err
	})
}

func (h mappingHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[mappingSpec](live)
	if err != nil {
		return err
	}
	if strings.Contains(was.Drift, "consumer") { // the one setting that can't be changed
		if err := h.Delete(ctx, live); err != nil {
			return err
		}
		return h.Create(ctx, desired)
	}
	spec, err := kit.SpecOf[mappingSpec](desired)
	if err != nil {
		return err
	}
	return h.change(ctx, desired, func(id *string) error {
		_, err := h.lambda.UpdateEventSourceMapping(ctx, &lambda.UpdateEventSourceMappingInput{
			UUID: id, Enabled: aws.Bool(true), FilterCriteria: criteria(spec), FunctionResponseTypes: responseTypes,
			BatchSize: aws.Int32(batchSize), MaximumBatchingWindowInSeconds: aws.Int32(0), ParallelizationFactor: aws.Int32(1),
			MaximumRetryAttempts: aws.Int32(-1), MaximumRecordAgeInSeconds: aws.Int32(-1),
		})
		return err
	})
}

func (h mappingHandler) Delete(ctx context.Context, live busker.Resource) error {
	return awskit.Gone(h.change(ctx, live, func(id *string) error {
		_, err := h.lambda.DeleteEventSourceMapping(ctx, &lambda.DeleteEventSourceMappingInput{UUID: id})
		return err
	}))
}

// change does something to every mapping with a resource's name. Lambda refuses while an
// earlier change to one is still under way.
func (h mappingHandler) change(ctx context.Context, r busker.Resource, do func(id *string) error) error {
	found, err := h.all(ctx)
	if err != nil {
		return err
	}
	for _, m := range found {
		stream, consumer := namesIn(*m.EventSourceArn)
		if pairName(h.Deployment, consumer, stream) != r.Name {
			continue
		}
		if err := kit.Retry(ctx, 3*time.Minute, func(err error) bool { return awskit.IsCode(err, "ResourceInUseException") }, func() error { return do(m.UUID) }); err != nil {
			return err
		}
	}
	return nil
}
