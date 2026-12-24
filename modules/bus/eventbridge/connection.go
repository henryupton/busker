package eventbridge

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	classic "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
	"github.com/henryupton/busker/modules/internal/kit"
)

// connectionHandler copies a secret into an EventBridge connection. AWS never returns the
// value, so the description records which secret and version it came from. Connections
// can't be tagged, so the name alone says whose they are.
type connectionHandler struct{ *session }

func (h connectionHandler) List(ctx context.Context, deployment string) ([]busker.Resource, error) {
	var found []string
	in := &classic.ListConnectionsInput{NamePrefix: aws.String(busker.Prefix(deployment))}
	for {
		page, err := h.classic.ListConnections(ctx, in)
		if err != nil {
			return nil, err
		}
		for _, c := range page.Connections {
			if c.ConnectionState != types.ConnectionStateDeleting {
				found = append(found, *c.Name)
			}
		}
		if in.NextToken = page.NextToken; in.NextToken == nil {
			return kit.Each(ctx, found, h.describe)
		}
	}
}

func (h connectionHandler) describe(ctx context.Context, name string) (*busker.Resource, error) {
	out, err := h.classic.DescribeConnection(ctx, &classic.DescribeConnectionInput{Name: &name})
	if err != nil {
		return nil, awskit.Gone(err)
	}
	var spec connectionSpec
	spec.Secret, spec.SecretVersion, _ = strings.Cut(aws.ToString(out.Description), versionMark)
	if out.AuthParameters != nil && out.AuthParameters.ApiKeyAuthParameters != nil {
		spec.Header = aws.ToString(out.AuthParameters.ApiKeyAuthParameters.ApiKeyName)
	}
	r := kit.Resource("connection", name, spec)
	return &r, nil
}

const versionMark = " version "

func (h connectionHandler) Create(ctx context.Context, desired busker.Resource) error {
	spec, value, err := h.read(ctx, desired)
	if err != nil {
		return err
	}
	_, err = h.classic.CreateConnection(ctx, &classic.CreateConnectionInput{
		Name: &desired.Name, Description: aws.String(spec.Secret + versionMark + spec.SecretVersion), AuthorizationType: types.ConnectionAuthorizationTypeApiKey,
		AuthParameters: &types.CreateConnectionAuthRequestParameters{
			ApiKeyAuthParameters: &types.CreateConnectionApiKeyAuthRequestParameters{ApiKeyName: &spec.Header, ApiKeyValue: value},
		},
	})
	return err
}

func (h connectionHandler) Update(ctx context.Context, _, desired busker.Resource) error {
	spec, value, err := h.read(ctx, desired)
	if err != nil {
		return err
	}
	_, err = h.classic.UpdateConnection(ctx, &classic.UpdateConnectionInput{
		Name: &desired.Name, Description: aws.String(spec.Secret + versionMark + spec.SecretVersion), AuthorizationType: types.ConnectionAuthorizationTypeApiKey,
		AuthParameters: &types.UpdateConnectionAuthRequestParameters{
			ApiKeyAuthParameters: &types.UpdateConnectionApiKeyAuthRequestParameters{ApiKeyName: &spec.Header, ApiKeyValue: value},
		},
	})
	return err
}

func (h connectionHandler) Delete(ctx context.Context, live busker.Resource) error {
	_, err := h.classic.DeleteConnection(ctx, &classic.DeleteConnectionInput{Name: &live.Name})
	return awskit.Gone(err)
}

// read fetches the version of the secret that the plan named.
func (h connectionHandler) read(ctx context.Context, r busker.Resource) (connectionSpec, *string, error) {
	spec, err := kit.SpecOf[connectionSpec](r)
	if err != nil {
		return spec, nil, err
	}
	id := strings.TrimPrefix(spec.Secret, awskit.SecretStore)
	out, err := h.secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: &id, VersionId: &spec.SecretVersion})
	if err != nil {
		return spec, nil, fmt.Errorf("read secret %s: %w", spec.Secret, err)
	}
	if aws.ToString(out.SecretString) == "" {
		return spec, nil, fmt.Errorf("secret %s has no text value", spec.Secret)
	}
	return spec, out.SecretString, nil
}

// withSecretVersions fills in each connection's current secret version, so a rotated
// secret shows up as a change.
func (s *session) withSecretVersions(ctx context.Context, desired []busker.Resource) error {
	for i, r := range desired {
		if r.Kind != "connection" {
			continue
		}
		spec, err := kit.SpecOf[connectionSpec](r)
		if err != nil {
			return err
		}
		id := strings.TrimPrefix(spec.Secret, awskit.SecretStore)
		out, err := s.secrets.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: &id})
		if err != nil {
			return fmt.Errorf("look up secret %s: %w", spec.Secret, err)
		}
		for version, stages := range out.VersionIdsToStages {
			if slices.Contains(stages, "AWSCURRENT") {
				spec.SecretVersion = version
			}
		}
		if spec.SecretVersion == "" {
			return fmt.Errorf("secret %s has no current version", spec.Secret)
		}
		desired[i] = kit.Resource(r.Kind, r.Name, spec)
	}
	return nil
}
