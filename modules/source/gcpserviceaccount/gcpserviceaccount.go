// Package gcpserviceaccount lets a Google Cloud service account publish as a source.
package gcpserviceaccount

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/henryupton/busker"
)

func init() { busker.RegisterSource("gcp-service-account", Source{}) }

type Source struct{}

type Config struct {
	Email string `json:"email" jsonschema_description:"The email address of the service account that publishes as this source."`
}

// The second form is for the accounts that Google makes, such as Compute Engine's default.
var email = regexp.MustCompile(`^([a-z][a-z0-9-]{4,28}[a-z0-9]@[a-z][a-z0-9-]{4,28}[a-z0-9]\.iam|[a-z0-9-]+@[a-z0-9.-]+)\.gserviceaccount\.com$`)

func (c Config) Validate() error {
	if c.Email == "" {
		return errors.New("email is required")
	}
	if !email.MatchString(c.Email) {
		return fmt.Errorf("email %q isn't a service account's", c.Email)
	}
	return nil
}

func (Source) Describe() busker.Description { return busker.Description{Config: Config{}} }

func (Source) Principal(s busker.Source) (busker.Principal, error) {
	c, err := busker.DecodeWith[Config](s.With)
	return busker.Principal{Kind: "gcp-service-account", ID: c.Email}, err
}
