// Package busker defines the language for brokering events and the interfaces modules implement.
package busker

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Broker is one deployment: the YAML, resolved and ready for a bus module.
type Broker struct {
	Bus          Bus           `json:"bus"`
	Sources      []Source      `json:"sources"`
	Destinations []Destination `json:"destinations"`
	Routes       []Route       `json:"routes"`
	Teardown     bool          `json:"teardown,omitempty"` // want nothing, remove what exists
	Worker       Worker        `json:"worker,omitzero"`
}

// Worker is the busker that delivers events, for a bus that's a Consumer.
type Worker struct {
	Version string `json:"version"` // different for each build
	Path    string `json:"path"`    // a Linux binary. Only set for an apply
}

type Bus struct {
	Name          string            `json:"name"`
	Driver        string            `json:"driver"`
	RetentionDays int               `json:"retention_days"`
	Labels        map[string]string `json:"labels,omitempty"`
	With          json.RawMessage   `json:"with,omitempty"`
}

type Source struct {
	Name      string            `json:"name"`
	Driver    string            `json:"driver"`
	Enabled   bool              `json:"enabled"`
	Events    []string          `json:"events"`
	Labels    map[string]string `json:"labels,omitempty"`
	With      json.RawMessage   `json:"with,omitempty"`
	Principal Principal         `json:"principal"`
}

type Destination struct {
	Name     string            `json:"name"`
	Driver   string            `json:"driver"`
	Enabled  bool              `json:"enabled"`
	Labels   map[string]string `json:"labels,omitempty"`
	With     json.RawMessage   `json:"with,omitempty"`
	Endpoint Endpoint          `json:"endpoint"`
}

// Route is a subscription with its wildcards expanded and its destination resolved.
type Route struct {
	Name        string            `json:"name"`
	Enabled     bool              `json:"enabled"` // false if the subscription, its destination or all its sources are off
	Sources     []string          `json:"sources"` // enabled sources only
	Types       []string          `json:"types"`   // empty means every type
	Destination Destination       `json:"destination"`
	Ordered     bool              `json:"ordered"`
	Attempts    int               `json:"attempts"`
	Payload     map[string]any    `json:"payload,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
}

// AttemptTimeout is how long a destination has to answer.
const AttemptTimeout = 10 * time.Second

// RetryWait is how long to leave after a failed attempt, counting from 1.
func RetryWait(attempt int) time.Duration { return min(time.Second<<min(attempt-1, 5), 20*time.Second) }

// LongestDelivery is how long an event can take to use up its attempts.
func (r Route) LongestDelivery() time.Duration {
	total := time.Duration(r.Attempts) * AttemptTimeout
	for i := 1; i < r.Attempts; i++ {
		total += RetryWait(i)
	}
	return total
}

// Principal is an identity allowed to publish. Kind says which cloud understands ID.
type Principal struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// Endpoint is somewhere events can be sent. Port says which protocol Address speaks.
type Endpoint struct {
	Port         string `json:"port"`
	Address      string `json:"address"`
	AuthHeader   string `json:"auth_header,omitempty"`
	Secret       string `json:"secret,omitempty"` // a reference, <store>:<name>
	MaxPerSecond int    `json:"max_per_second,omitempty"`
}

type Module interface {
	Describe() Description
}

type Description struct {
	Config       any      // zero value of the struct that decodes with:
	Capabilities []string // buses: "ordering", "rate-limit"
	Principals   []string // buses: principal kinds accepted
	Ports        []string // buses: ports delivered to
}

type SourceModule interface {
	Module
	Principal(s Source) (Principal, error)
}

type DestinationModule interface {
	Module
	Endpoint(d Destination) (Endpoint, error)
}

type BusModule interface {
	Module
	Provisioner
	Publisher(ctx context.Context, b Bus) (Publisher, error)
}

// Provisioner is required for buses and optional for destinations. A destination module's
// Plan is called even when no destination uses it, so that it can remove what's left over.
type Provisioner interface {
	Plan(ctx context.Context, b Broker) (Plan, error)
	Apply(ctx context.Context, b Broker, p Plan) error
}

// Checker is optional. It reports problems busker can find without calling a cloud.
type Checker interface {
	Check(b Broker) []error
}

// Reporter is optional. After an apply, busker prints what it returns, such as an address
// that publishers need.
type Reporter interface {
	Report(ctx context.Context, b Broker) (string, error)
}

type Publisher interface {
	Publish(ctx context.Context, events ...Event) error
}

// Consumer is for buses that can't deliver events themselves. Wherever the bus module runs
// it, busker worker calls Consume, which reads events and passes each one to deliver until
// ctx is done. b has only what a worker needs: the bus, and the routes that are turned on.
type Consumer interface {
	Consume(ctx context.Context, b Broker, deliver DeliverFunc) error
}

// DeliverFunc maps one event, in JSON, and sends it to a route's destination. The error is a
// *DeliveryError if the event can't be delivered and should be dead-lettered. Any other error
// means there wasn't time to find out.
type DeliverFunc func(ctx context.Context, route string, event []byte) error

// DeliveryError is why busker gave up on an event.
type DeliveryError struct {
	Attempts int
	Err      error
}

func (e *DeliveryError) Error() string { return e.Err.Error() }
func (e *DeliveryError) Unwrap() error { return e.Err }

// Sender delivers to one kind of port, for a bus that's a Consumer. Anything but a clear
// success is an error, and its text ends up in the dead-letter queue.
type Sender interface {
	Send(ctx context.Context, to Endpoint, secret string, m Message) error
}

// ErrRefusedSecret is in the error if the destination didn't accept the secret. busker then
// reads the secret again, in case it's been changed.
var ErrRefusedSecret = errors.New("the destination refused the secret")

type Message struct {
	ID    string // the same each time an event is sent, and unique to it
	Group string // only if the route is ordered: messages in one group stay in order
	Body  []byte
}

// SecretStore reads secrets for a bus that's a Consumer.
type SecretStore interface {
	Secret(ctx context.Context, name string) (string, error)
}

// Resource is one thing in a cloud, described as plain data.
type Resource struct {
	Kind      string         `json:"kind"`
	Name      string         `json:"name"`
	Spec      map[string]any `json:"spec"`
	Fixed     []string       `json:"fixed,omitempty"` // spec fields that can't change in place
	HoldsData bool           `json:"holds_data,omitempty"`
}

type Action string

const (
	Create  Action = "create"
	Update  Action = "update"
	Replace Action = "replace"
	Delete  Action = "delete"
)

type Change struct {
	Action  Action    `json:"action"`
	Desired *Resource `json:"desired,omitempty"`
	Live    *Resource `json:"live,omitempty"`
	Fields  []string  `json:"fields,omitempty"` // spec fields that differ
}

// Resource is the desired resource, or the live one if the change is a delete.
func (c Change) Resource() Resource {
	if c.Desired != nil {
		return *c.Desired
	}
	return *c.Live
}

type Plan struct {
	Changes []Change `json:"changes"`
}

// ApplyError reports an apply that stopped partway. Done lists the changes already made.
type ApplyError struct {
	Done []Change
	Err  error
}

func (e *ApplyError) Error() string { return e.Err.Error() }
func (e *ApplyError) Unwrap() error { return e.Err }
