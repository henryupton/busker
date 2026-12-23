// Package fake has modules for tests. They call nothing outside the process.
package fake

import (
	"context"
	"errors"

	"github.com/henryupton/busker"
)

// Bus returns Changes as its plan, or Teardown when everything is to be removed. It
// appends each change it applies to Log, and fails on the resource named Fail.
type Bus struct {
	Capabilities []string
	Problems     []error
	Changes      []busker.Change
	Teardown     []busker.Change
	Fail         string
	Log          *[]string
}

type busConfig struct {
	Region string `json:"region"`
}

func (b Bus) Describe() busker.Description {
	return busker.Description{Config: busConfig{}, Capabilities: b.Capabilities, Principals: []string{"fake"}, Ports: []string{"http"}}
}

func (b Bus) Check(busker.Broker) []error { return b.Problems }

func (b Bus) Plan(_ context.Context, br busker.Broker) (busker.Plan, error) {
	if br.Teardown {
		return busker.Plan{Changes: b.Teardown}, nil
	}
	return busker.Plan{Changes: b.Changes}, nil
}

func (b Bus) Apply(_ context.Context, _ busker.Broker, p busker.Plan) error {
	return record(b.Log, "bus", p, b.Fail)
}

func (b Bus) Report(_ context.Context, br busker.Broker) (string, error) {
	return "The bus is called " + br.Bus.Name + ".", nil
}

func (b Bus) Publisher(context.Context, busker.Bus) (busker.Publisher, error) {
	return publisher{b.Log}, nil
}

type publisher struct{ log *[]string }

func (p publisher) Publish(_ context.Context, events ...busker.Event) error {
	for _, e := range events {
		*p.log = append(*p.log, "publish "+e.Source+" "+e.Type+" "+e.Subject+" "+string(e.Data))
	}
	return nil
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

func (q Queue) Apply(_ context.Context, _ busker.Broker, p busker.Plan) error {
	return record(q.Log, "queue", p, "")
}

// record adds one entry for each call, so tests can see how the changes were grouped.
func record(log *[]string, module string, p busker.Plan, fail string) error {
	entry := module + ":"
	for i, c := range p.Changes {
		if name := c.Resource().Name; name == fail {
			return &busker.ApplyError{Done: p.Changes[:i], Err: errors.New("create " + name + ": access denied")}
		}
		entry += " " + string(c.Action) + " " + c.Resource().Name
	}
	*log = append(*log, entry)
	return nil
}
