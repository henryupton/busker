package main

import (
	"fmt"
	"regexp"

	"github.com/henryupton/busker"
)

func init() { busker.RegisterDestination("internal-api", InternalAPI{}) }

// InternalAPI delivers to one of the company's own services. They all follow the same
// pattern for addresses and secrets, so the YAML only has to name the service.
type InternalAPI struct{}

type Config struct {
	Service string `json:"service" jsonschema_description:"The service's name, such as orders."`
}

var serviceName = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

func (c Config) Validate() error {
	if !serviceName.MatchString(c.Service) {
		return fmt.Errorf("service %q can only use lowercase letters, digits and hyphens", c.Service)
	}
	return nil
}

func (InternalAPI) Describe() busker.Description { return busker.Description{Config: Config{}} }

func (InternalAPI) Endpoint(d busker.Destination) (busker.Endpoint, error) {
	c, err := busker.DecodeWith[Config](d.With)
	return busker.Endpoint{
		Port:       "http",
		Address:    "https://" + c.Service + ".internal.example.com/events",
		AuthHeader: "Api-Key",
		Secret:     "aws-secretsmanager:" + c.Service + "/events-api-key",
	}, err
}
