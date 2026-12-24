package msk

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/awsworker"
	"github.com/henryupton/busker/modules/internal/kit"
)

// aliasHandler gives the function a name for each subscription. They all run the same code.
type aliasHandler struct{ *session }

const latest = "$LATEST"

func (h aliasHandler) function() *string { return aws.String(awsworker.FunctionName(h.Deployment)) }

func (h aliasHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	var out []busker.Resource
	pages := lambda.NewListAliasesPaginator(h.worker.Lambda, &lambda.ListAliasesInput{FunctionName: h.function()})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, awskit.Gone(err)
		}
		for _, a := range page.Aliases {
			if strings.HasPrefix(*a.Name, busker.Prefix(deployment)) {
				out = append(out, kit.Resource("alias", *a.Name, aliasSpec{Drift: kit.Drift(map[string]bool{
					"version": aws.ToString(a.FunctionVersion) == latest,
					"routing": a.RoutingConfig == nil || len(a.RoutingConfig.AdditionalVersionWeights) == 0,
				})}))
			}
		}
	}
	return out, nil
}

func (h aliasHandler) Create(ctx context.Context, desired busker.Resource) error {
	_, err := h.worker.Lambda.CreateAlias(ctx, &lambda.CreateAliasInput{FunctionName: h.function(), Name: &desired.Name, FunctionVersion: aws.String(latest)})
	return err
}

func (h aliasHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	_, err := h.worker.Lambda.UpdateAlias(ctx, &lambda.UpdateAliasInput{
		FunctionName: h.function(), Name: &desired.Name, FunctionVersion: aws.String(latest), RoutingConfig: &types.AliasRoutingConfiguration{},
	})
	return err
}

func (h aliasHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.worker.Lambda.DeleteAlias(ctx, &lambda.DeleteAliasInput{FunctionName: h.function(), Name: &live.Name})
	return awskit.Gone(err)
}
