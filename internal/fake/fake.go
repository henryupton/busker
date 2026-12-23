// Package fake has modules for tests. They call nothing outside the process.
package fake

import (
	"context"
	"errors"

	"github.com/henryupton/busker"
)

// Bus returns Changes as its plan and appends each change it applies to Log.
type Bus struct {
	Capabilities []string
	Problems     []error
	Changes      []busker.Change
	Log          *[]string
}

type busConfig struct {
	Region string `json:"region"`
}

func (b Bus) Describe() busker.Description {
	return busker.Description{Config: busConfig{}, Capabilities: b.Capabilities, Principals: []string{"fake"}, Ports: []string{"http"}}
}

func (b Bus) Check(busker.Broker) []error { return b.Problems }

func (b Bus) Plan(context.Context, busker.Broker) (busker.Plan, error) {
	return busker.Plan{Changes: b.Changes}, nil
}

func (b Bus) Apply(_ context.Context, p busker.Plan) error { return record(b.Log, "bus", p) }

func (b Bus) Publisher(context.Context, busker.Bus) (busker.Publisher, error) {
	return nil, errors.New("the fake bus can't publish")
}

// Source gives an identity of the given kind.
type Source struct{ Kind string }

type sourceConfig struct {
	RoleARN string `json:"role_arn"`
}

func (s Source) Describe() busker.Description { return busker.Description{Config: sourceConfig{}} }

func (s Source) Principal(src busker.Source) (busker.Principal, error) {
	return busker.Principal{Kind: s.Kind, ID: src.Name}, nil
}

// Destination gives an endpoint on the given port.
type Destination struct{ Port string }

type destinationConfig struct {
	MaxPerSecond int `json:"max_per_second"`
}

func (d Destination) Describe() busker.Description {
	return busker.Description{Config: destinationConfig{}}
}

func (d Destination) Endpoint(dst busker.Destination) (busker.Endpoint, error) {
	c, err := busker.DecodeWith[destinationConfig](dst.With)
	return busker.Endpoint{Port: d.Port, Address: dst.Name, MaxPerSecond: c.MaxPerSecond}, err
}

// Queue is a destination that manages resources of its own.
type Queue struct {
	Destination
	Changes []busker.Change
	Log     *[]string
}

func (q Queue) Plan(context.Context, busker.Broker) (busker.Plan, error) {
	return busker.Plan{Changes: q.Changes}, nil
}

func (q Queue) Apply(_ context.Context, p busker.Plan) error { return record(q.Log, "queue", p) }

func record(log *[]string, module string, p busker.Plan) error {
	for _, c := range p.Changes {
		r := c.Desired
		if r == nil {
			r = c.Live
		}
		*log = append(*log, module+": "+string(c.Action)+" "+r.Name)
	}
	return nil
}
