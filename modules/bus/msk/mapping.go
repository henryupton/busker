package msk

import (
	"context"
	"crypto/rand"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awsworker"
	"github.com/henryupton/busker/modules/internal/kit"
	"github.com/henryupton/busker/reconcile"
)

// mappingHandler manages the event source mappings, which are what make Lambda read a topic
// and call one of the worker's aliases with what it finds.
type mappingHandler struct{ *session }

const (
	batchSize = 100
	// maxRetries is for a worker that keeps crashing, which would otherwise hold up its
	// partition until the events expire. A run that only gets through part of a batch counts
	// too, and each finishes at least one event, so this can't be less than batchSize.
	maxRetries = 100
)

// roleHandler keeps the worker's role until Lambda has finished with it. Lambda deletes its
// network interfaces with that role, and leaves them in the cluster's network if it can't.
type roleHandler struct {
	reconcile.Handler
	worker *awsworker.Worker
}

func (h roleHandler) Delete(ctx context.Context, live busker.Resource) error {
	if err := h.worker.AwaitMappings(ctx); err != nil {
		return err
	}
	return h.Handler.Delete(ctx, live)
}

func (h mappingHandler) List(ctx context.Context, _ string) ([]busker.Resource, error) {
	found, err := h.all(ctx)
	if err != nil {
		return nil, err
	}
	var out []busker.Resource
	for _, m := range found {
		out = append(out, h.describe(m))
	}
	return out, nil
}

// all lists the worker's mappings from busker's own topics.
func (h mappingHandler) all(ctx context.Context) ([]types.EventSourceMappingConfiguration, error) {
	found, err := h.worker.Mappings(ctx)
	return slices.DeleteFunc(found, func(m types.EventSourceMappingConfiguration) bool {
		topic, alias := namesIn(m)
		ours := busker.Prefix(h.Deployment)
		return !strings.HasPrefix(topic, ours) || !strings.HasPrefix(alias, ours)
	}), err
}

// namesIn returns "" for what isn't there. A function's ARN ends in the alias, if there is one.
func namesIn(m types.EventSourceMappingConfiguration) (topic, alias string) {
	if len(m.Topics) == 1 {
		topic = m.Topics[0]
	}
	if parts := strings.Split(aws.ToString(m.FunctionArn), ":"); len(parts) == 8 {
		alias = parts[7]
	}
	return topic, alias
}

func (h mappingHandler) describe(m types.EventSourceMappingConfiguration) busker.Resource {
	topic, alias := namesIn(m)
	spec := mappingSpec{Topic: topic, Alias: alias}
	var filtered bool
	spec.Source, spec.Types, filtered = filter.Read(m.FilterCriteria)
	group, least := "", int32(0)
	if p := m.ProvisionedPollerConfig; p != nil {
		spec.Pollers, group, least = int(aws.ToInt32(p.MaximumPollers)), aws.ToString(p.PollerGroupName), aws.ToInt32(p.MinimumPollers)
	}
	failures := m.DestinationConfig != nil && m.DestinationConfig.OnFailure != nil && aws.ToString(m.DestinationConfig.OnFailure.Destination) == *h.onFailure().OnFailure.Destination
	spec.Drift = kit.Drift(map[string]bool{
		"cluster":  aws.ToString(m.EventSourceArn) == h.config.ClusterARN,
		"state":    !slices.Contains([]string{"Disabled", "Disabling"}, aws.ToString(m.State)),
		"filter":   filtered,
		"batching": aws.ToInt32(m.BatchSize) == batchSize && aws.ToInt32(m.MaximumBatchingWindowInSeconds) == 0,
		"retries":  aws.ToInt32(m.MaximumRetryAttempts) == maxRetries && aws.ToInt32(m.MaximumRecordAgeInSeconds) == -1 && !aws.ToBool(m.BisectBatchOnFunctionError),
		"failures": failures,
		"response": slices.Equal(m.FunctionResponseTypes, awsworker.ResponseTypes),
		"pollers":  group == awsworker.FunctionName(h.Deployment) && least == 1,
	})
	return kit.Resource("mapping", pairName(h.Deployment, alias, topic), spec)
}

// onFailure is where Lambda puts a batch it's given up on.
func (h mappingHandler) onFailure() *types.DestinationConfig {
	return &types.DestinationConfig{OnFailure: &types.OnFailure{Destination: aws.String("kafka://" + failuresName(h.Deployment))}}
}

func (h mappingHandler) pollers(spec mappingSpec) *types.ProvisionedPollerConfig {
	return &types.ProvisionedPollerConfig{MinimumPollers: aws.Int32(1), MaximumPollers: aws.Int32(int32(spec.Pollers)), PollerGroupName: aws.String(awsworker.FunctionName(h.Deployment))}
}

func (h mappingHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, err := kit.SpecOf[mappingSpec](desired)
	if err != nil {
		return err
	}
	function := h.ARN("lambda", "function:"+awsworker.FunctionName(h.Deployment)+":"+spec.Alias)
	// A consumer group that's been used before carries on from where it stopped, so a
	// subscription that's turned back on needs a new one to skip what it missed.
	group := busker.Name(h.Deployment, 160, strings.TrimPrefix(desired.Name, busker.Prefix(h.Deployment))) + "--" + strings.ToLower(rand.Text()[:8])
	return h.worker.CreateMapping(ctx, &lambda.CreateEventSourceMappingInput{
		FunctionName: &function, EventSourceArn: &h.config.ClusterARN, Topics: []string{spec.Topic}, Tags: h.Tags(nil),
		AmazonManagedKafkaEventSourceConfig: &types.AmazonManagedKafkaEventSourceConfig{ConsumerGroupId: &group},
		// LATEST can miss events that are published while the mapping is being set up.
		StartingPosition: types.EventSourcePositionAtTimestamp, StartingPositionTimestamp: &h.started,
		FilterCriteria: filter.Criteria(spec.Source, spec.Types), FunctionResponseTypes: awsworker.ResponseTypes,
		BatchSize: aws.Int32(batchSize), MaximumBatchingWindowInSeconds: aws.Int32(0), ProvisionedPollerConfig: h.pollers(spec),
		MaximumRetryAttempts: aws.Int32(maxRetries), MaximumRecordAgeInSeconds: aws.Int32(-1), BisectBatchOnFunctionError: aws.Bool(false), // splitting a batch breaks its order
		DestinationConfig: h.onFailure(),
	})
}

func (h mappingHandler) Update(ctx context.Context, live, desired busker.Resource) error {
	was, err := kit.SpecOf[mappingSpec](live)
	if err != nil {
		return err
	}
	if strings.Contains(was.Drift, "cluster") { // the one setting that can't be changed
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
		return h.worker.UpdateMapping(ctx, &lambda.UpdateEventSourceMappingInput{
			UUID: id, Enabled: aws.Bool(true), FilterCriteria: filter.Criteria(spec.Source, spec.Types), FunctionResponseTypes: awsworker.ResponseTypes,
			BatchSize: aws.Int32(batchSize), MaximumBatchingWindowInSeconds: aws.Int32(0), ProvisionedPollerConfig: h.pollers(spec),
			MaximumRetryAttempts: aws.Int32(maxRetries), MaximumRecordAgeInSeconds: aws.Int32(-1), BisectBatchOnFunctionError: aws.Bool(false), // splitting a batch breaks its order
			DestinationConfig: h.onFailure(),
		})
	})
}

func (h mappingHandler) Delete(ctx context.Context, live busker.Resource) error {
	return h.change(ctx, live, func(id *string) error { return h.worker.DeleteMapping(ctx, id) })
}

// change does something to every mapping with a resource's name.
func (h mappingHandler) change(ctx context.Context, r busker.Resource, do func(id *string) error) error {
	found, err := h.all(ctx)
	if err != nil {
		return err
	}
	for _, m := range found {
		topic, alias := namesIn(m)
		if pairName(h.Deployment, alias, topic) != r.Name {
			continue
		}
		if err := do(m.UUID); err != nil {
			return err
		}
	}
	return nil
}
