// Package gcpsecretmanager reads destinations' secrets from Google Cloud Secret Manager.
package gcpsecretmanager

import (
	"context"
	"encoding/base64"
	"os"
	"sync"

	"google.golang.org/api/option"
	"google.golang.org/api/secretmanager/v1"

	"github.com/henryupton/busker"
	"github.com/henryupton/busker/modules/internal/gcpkit"
)

func init() { busker.RegisterSecretStore("gcp-secretmanager", store{}) }

// ProjectVariable says which project a secret without a full path is in.
const ProjectVariable = "GOOGLE_CLOUD_PROJECT"

var client = sync.OnceValues(func() (*secretmanager.Service, error) {
	ctx := context.Background()
	c, err := gcpkit.NewClient(ctx, os.Getenv(ProjectVariable))
	if err != nil {
		return nil, err
	}
	return secretmanager.NewService(ctx, option.WithHTTPClient(c))
})

type store struct{}

// Secret reads the latest version.
func (store) Secret(ctx context.Context, name string) (string, error) {
	c, err := client()
	if err != nil {
		return "", err
	}
	out, err := c.Projects.Secrets.Versions.Access(gcpkit.SecretPath(os.Getenv(ProjectVariable), name) + "/versions/latest").Context(ctx).Do()
	if err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(out.Payload.Data)
	return string(raw), err
}
