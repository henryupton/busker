package eventbridge

import (
	"context"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	classic "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// apiDestinationHandler manages the URLs EventBridge posts to. Like connections, they
// can't be tagged.
type apiDestinationHandler struct{ *session }

func (h apiDestinationHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	var out []busker.Resource
	in := &classic.ListApiDestinationsInput{NamePrefix: aws.String(busker.Prefix(deployment))}
	for {
		page, err := h.classic.ListApiDestinations(ctx, in)
		if err != nil {
			return nil, err
		}
		for _, d := range page.ApiDestinations {
			out = append(out, kit.Resource("api-destination", *d.Name, apiDestinationSpec{
				URL: aws.ToString(d.InvocationEndpoint), Connection: nameInARN(aws.ToString(d.ConnectionArn)), MaxPerSecond: int(aws.ToInt32(d.InvocationRateLimitPerSecond)),
			}))
		}
		if in.NextToken = page.NextToken; in.NextToken == nil {
			return out, nil
		}
	}
}

func (h apiDestinationHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, connection, err := h.read(ctx, desired)
	if err != nil {
		return err
	}
	_, err = h.classic.CreateApiDestination(ctx, &classic.CreateApiDestinationInput{
		Name: &desired.Name, ConnectionArn: connection, HttpMethod: types.ApiDestinationHttpMethodPost,
		InvocationEndpoint: &spec.URL, InvocationRateLimitPerSecond: aws.Int32(int32(spec.MaxPerSecond)),
	})
	return err
}

func (h apiDestinationHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	spec, connection, err := h.read(ctx, desired)
	if err != nil {
		return err
	}
	_, err = h.classic.UpdateApiDestination(ctx, &classic.UpdateApiDestinationInput{
		Name: &desired.Name, ConnectionArn: connection, HttpMethod: types.ApiDestinationHttpMethodPost,
		InvocationEndpoint: &spec.URL, InvocationRateLimitPerSecond: aws.Int32(int32(spec.MaxPerSecond)),
	})
	return err
}

func (h apiDestinationHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.classic.DeleteApiDestination(ctx, &classic.DeleteApiDestinationInput{Name: &live.Name})
	return awskit.Gone(err)
}

func (h apiDestinationHandler) read(ctx context.Context, r busker.Resource) (apiDestinationSpec, *string, error) {
	spec, err := kit.SpecOf[apiDestinationSpec](r)
	if err != nil {
		return spec, nil, err
	}
	out, err := h.classic.DescribeConnection(ctx, &classic.DescribeConnectionInput{Name: &spec.Connection})
	if err != nil {
		return spec, nil, fmt.Errorf("find connection %s: %w", spec.Connection, err)
	}
	return spec, out.ConnectionArn, nil
}

// nameInARN gets the name from an ARN ending <kind>/<name>/<generated ID>.
func nameInARN(arn string) string {
	parts := strings.Split(arn, "/")
	if len(parts) < 3 {
		return ""
	}
	return parts[len(parts)-2]
}
