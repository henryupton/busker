package awsworker

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

const maxFilterBytes = 4096 // AWS's limit

// Filter decides which events Lambda gives the worker. It's the name of the field Lambda
// puts an event in, which depends on the bus.
type Filter string

// pattern has the source in it because the stream or topic proves who published an event,
// and the event itself could claim anything.
func (f Filter) pattern(source string, eventTypes []string) string {
	event := map[string][]string{"source": {source}}
	if len(eventTypes) > 0 {
		event["type"] = eventTypes
	}
	raw, err := json.Marshal(map[Filter]any{f: event})
	if err != nil {
		panic(err) // only strings, so it can't fail
	}
	return string(raw)
}

func (f Filter) Criteria(source string, eventTypes []string) *types.FilterCriteria {
	return &types.FilterCriteria{Filters: []types.Filter{{Pattern: aws.String(f.pattern(source, eventTypes))}}}
}

// Read undoes Criteria. ok is false if it isn't something Criteria could have made.
func (f Filter) Read(c *types.FilterCriteria) (source string, eventTypes []string, ok bool) {
	if c == nil || len(c.Filters) != 1 {
		return "", nil, false
	}
	pattern := aws.ToString(c.Filters[0].Pattern)
	var in map[Filter]struct{ Source, Type []string }
	if json.Unmarshal([]byte(pattern), &in) != nil || len(in[f].Source) != 1 {
		return "", nil, false
	}
	source, eventTypes = in[f].Source[0], in[f].Type
	return source, eventTypes, awskit.SameJSON(pattern, f.pattern(source, eventTypes))
}

// ResponseTypes lets the worker say which events it didn't finish.
var ResponseTypes = []types.FunctionResponseType{types.FunctionResponseTypeReportBatchItemFailures}

// Mappings lists what makes Lambda read from somewhere and call the worker. The function is
// busker's, so they are too, and there's no need to read each one's tags. AWS can list only
// one function's, but it leaves out those that call an alias.
func (w *Worker) Mappings(ctx context.Context) ([]types.EventSourceMappingConfiguration, error) {
	all, err := w.mappings(ctx)
	return slices.DeleteFunc(all, func(m types.EventSourceMappingConfiguration) bool { return aws.ToString(m.State) == "Deleting" }), err
}

// AwaitMappings waits until the deleted ones have gone, which can take minutes.
func (w *Worker) AwaitMappings(ctx context.Context) error {
	return kit.Until(ctx, 10*time.Minute, func() (bool, error) {
		left, err := w.mappings(ctx)
		return len(left) == 0, err
	})
}

func (w *Worker) mappings(ctx context.Context) ([]types.EventSourceMappingConfiguration, error) {
	var out []types.EventSourceMappingConfiguration
	function := w.ARN("lambda", "function:"+FunctionName(w.Deployment))
	pages := lambda.NewListEventSourceMappingsPaginator(w.Lambda, &lambda.ListEventSourceMappingsInput{})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range page.EventSourceMappings {
			calls := aws.ToString(m.FunctionArn)
			if calls == function || strings.HasPrefix(calls, function+":") {
				out = append(out, m)
			}
		}
	}
	return out, nil
}

// CreateMapping waits for the role. Lambda checks that it can read the bus, and a new role
// takes time to work.
func (w *Worker) CreateMapping(ctx context.Context, in *lambda.CreateEventSourceMappingInput) error {
	return kit.Retry(ctx, time.Minute, func(err error) bool {
		return awskit.IsCode(err, "InvalidParameterValueException") && strings.Contains(err.Error(), "role")
	}, func() error {
		_, err := w.Lambda.CreateEventSourceMapping(ctx, in)
		return err
	})
}

func (w *Worker) UpdateMapping(ctx context.Context, in *lambda.UpdateEventSourceMappingInput) error {
	return whileInUse(ctx, func() error {
		_, err := w.Lambda.UpdateEventSourceMapping(ctx, in)
		return err
	})
}

func (w *Worker) DeleteMapping(ctx context.Context, id *string) error {
	return awskit.Gone(whileInUse(ctx, func() error {
		_, err := w.Lambda.DeleteEventSourceMapping(ctx, &lambda.DeleteEventSourceMappingInput{UUID: id})
		return err
	}))
}

// whileInUse retries, because Lambda refuses while an earlier change is still under way.
func whileInUse(ctx context.Context, do func() error) error {
	return kit.Retry(ctx, 3*time.Minute, func(err error) bool { return awskit.IsCode(err, "ResourceInUseException") }, do)
}
