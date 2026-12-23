# Writing a module

A module is a Go package that registers a driver. You compile it into your own `busker`, and people use it by naming the driver in YAML.

| Kind | Answers | Interface |
|---|---|---|
| Source | Which identity may publish as this source? | `busker.SourceModule` |
| Destination | Where do events go, and how do they get in? | `busker.DestinationModule` |
| Bus | How do events move, and what infrastructure does that take? | `busker.BusModule` |

The interfaces can change until `v0.3.0`.

## A destination

This one saves people from repeating an address and a secret that follow a pattern. The full example is in [`examples/custom`](../examples/custom).

```go
// examples/custom/internalapi.go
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
```

```yaml
# examples/custom/broker/destinations/orders.yml
destination:
  name: orders
  driver: internal-api
  with:
    service: orders
```

`Port` says which protocol the address speaks. The bus must accept it: EventBridge takes `http` and `aws-sqs`.

A destination that also creates infrastructure can implement `busker.Provisioner`, as a bus does.

## Building it in

A custom `busker` is a short `main.go` that imports your modules and calls `cli.Main`:

```go
// examples/custom/main.go
package main

import (
	"github.com/henryupton/busker/cli"
	_ "github.com/henryupton/busker/modules" // the built-in modules
)

func main() { cli.Main() }
```

If your module is in another package, import it here for its side effects, as the built-in ones are.

```bash
go mod init example.com/mybusker
go get github.com/henryupton/busker@v0.2.0
go build -o busker .
```

## Settings

`Describe` returns the zero value of the struct that `with:` decodes into.

- An unknown key in `with:` is an error.
- If the struct has a `Validate() error` method, `busker check` runs it.
- In `busker schema`, a field is required unless its JSON tag has `omitempty`. A `jsonschema_description` tag gives editors its help text, and [other rules](https://github.com/invopop/jsonschema#example) go in a `jsonschema` tag.
- The struct can't contain itself, directly or through another type.

`Endpoint` and `Principal` must work from the settings alone. `busker check` calls them, and it runs offline.

## A source

A source module returns a `busker.Principal`. `Kind` names the type of identity, and the bus must accept it: EventBridge takes `aws-iam`. `ID` is the identity itself, such as a role's ARN.

## A bus

A bus module creates its own infrastructure and publishes events.

| Method | Does |
|---|---|
| `Describe` | Lists the principals and ports the bus accepts, and its capabilities: `ordering` and `rate-limit` |
| `Plan` | Compares what the broker needs with what exists. When `Teardown` is set, it needs nothing |
| `Apply` | Makes the changes in a plan |
| `Publisher` | Returns a `busker.Publisher` for the bus |
| `Check` (optional) | Reports problems it can find offline, such as a size limit |
| `Report` (optional) | Returns text to print after an apply, such as the bus's address |

busker splits a plan and calls `Apply` once for what to create and update, and once for what to delete. That lets it create a destination before the bus, and delete it after.

### Managing resources

`Plan` and `Apply` can work however you like. The `reconcile` package does most of it for you if you describe each resource as data and write a `Handler` for each kind, with `List`, `Create`, `Update` and `Delete`. The EventBridge module's `Plan` is short because of it:

```go
// modules/bus/eventbridge/eventbridge.go
	live, err := reconcile.Live(ctx, s.kinds(), b.Bus.Name)
	if err != nil {
		return busker.Plan{}, err
	}
	return reconcile.Diff(desired, live), nil
```

- **Names:** build them with `busker.Name`, and list by `busker.Prefix`. There's no state file, so that's how a later run finds resources whose YAML has gone.
- **Tags:** tag each resource `busker:deployment` with the deployment's name. If something has the right name and the wrong tag, return `reconcile.ErrNotOurs`.
- **`Fixed`:** list the fields the cloud can't change in place. The plan shows a replacement when one changes.
- **`HoldsData`:** set it on anything that holds events. busker won't delete it without `--allow-data-loss`.
- **`reconcile.Settle`:** call it after an apply. It waits until each `List` shows the changes, because cloud lists can be a minute behind.

### Testing a bus

The `conformance` package deploys a broker to a real bus, publishes events and checks what arrives. It covers identity, filtering, mapping, ordering, retries, dead letters, changes and clean-up. You write a `conformance.Harness` that tells it how to publish and where to look, then run it:

```go
// modules/bus/eventbridge/conformance_test.go
func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, newHarness(t))
}
```

A bus that passes gives [the guarantees in the design](design.md#what-each-bus-guarantees). The [EventBridge harness](../modules/bus/eventbridge/conformance_test.go) is a full example. It has a build tag, so a plain `go test ./...` doesn't touch a cloud.
