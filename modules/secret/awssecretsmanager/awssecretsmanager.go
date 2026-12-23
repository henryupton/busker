// Package awssecretsmanager reads destinations' secrets from AWS Secrets Manager.
package awssecretsmanager

import (
	"context"
	"errors"
	"sync"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/awskit"
)

func init() { busker.RegisterSecretStore("aws-secretsmanager", store{}) }

var client = sync.OnceValues(func() (*secretsmanager.Client, error) {
	cfg, err := config.LoadDefaultConfig(context.Background())
	return secretsmanager.NewFromConfig(cfg), err
})

type store struct{}

// Secret takes a secret's name, or its ARN if it's in another Region.
func (store) Secret(ctx context.Context, name string) (string, error) {
	c, err := client()
	if err != nil {
		return "", err
	}
	out, err := c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: &name}, func(o *secretsmanager.Options) {
		if region := awskit.ARNField(name, 3); region != "" {
			o.Region = region
		}
	})
	if err != nil {
		return "", err
	}
	if out.SecretString == nil {
		return "", errors.New("it's binary, and a header needs text")
	}
	return *out.SecretString, nil
}
