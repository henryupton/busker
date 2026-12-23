// Package http sends events to an HTTPS endpoint.
package http

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"

	"github.com/henryupton/busker"
)

func init() { busker.RegisterDestination("http", Destination{}) }

type Destination struct{}

type Config struct {
	URL          string `json:"url"`
	Auth         *Auth  `json:"auth,omitempty"`
	MaxPerSecond *int   `json:"max_per_second,omitempty"`
}

// Auth sends a secret in a request header. Secret is a reference, never the value.
type Auth struct {
	Header string `json:"header"`
	Secret string `json:"secret"`
}

var (
	headerName = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")
	secretRef  = regexp.MustCompile(`^[a-z][a-z0-9-]*:.+$`)
)

func (c Config) Validate() error {
	if c.URL == "" {
		return errors.New("url is required")
	}
	u, err := url.Parse(c.URL)
	switch {
	case err != nil:
		return errors.New("url isn't valid") // the parse error repeats the URL, which could hold a password
	case u.Scheme != "https":
		return errors.New("url must start with https://")
	case u.Hostname() == "":
		return errors.New("url has no host")
	case u.User != nil:
		return errors.New("url can't hold a username or password, so use auth")
	case c.MaxPerSecond != nil && *c.MaxPerSecond < 1:
		return errors.New("max_per_second must be at least 1")
	case c.Auth == nil:
		return nil
	case c.Auth.Header == "" || c.Auth.Secret == "":
		return errors.New("auth needs both header and secret")
	case !headerName.MatchString(c.Auth.Header):
		return fmt.Errorf("auth.header %q isn't a header name", c.Auth.Header)
	case !secretRef.MatchString(c.Auth.Secret):
		return errors.New("auth.secret must say where the secret is kept, such as aws-secretsmanager:crm/api-key")
	}
	return nil
}

func (Destination) Describe() busker.Description { return busker.Description{Config: Config{}} }

func (Destination) Endpoint(d busker.Destination) (busker.Endpoint, error) {
	c, err := busker.DecodeWith[Config](d.With)
	if err != nil {
		return busker.Endpoint{}, err
	}
	out := busker.Endpoint{Port: "http", Address: c.URL}
	if c.Auth != nil {
		out.AuthHeader, out.Secret = c.Auth.Header, c.Auth.Secret
	}
	if c.MaxPerSecond != nil {
		out.MaxPerSecond = *c.MaxPerSecond
	}
	return out, nil
}
