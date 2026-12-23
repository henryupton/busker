# busker design

**Status:** agreed. The current release, `v0.1.0`, is an EventBridge-only version built on Terraform. This design replaces it.

busker is a language for brokering events. You declare who publishes, where events can go and which events go where. A bus module turns that into working infrastructure, and you choose the bus: Amazon EventBridge, Google Cloud Pub/Sub, Amazon Kinesis Data Streams or Amazon MSK.

## Scope

| In scope | Out of scope |
|---|---|
| One YAML language that works the same on each bus | Bridging events between two buses |
| Four built-in buses, plus modules other people write in Go | Joins, aggregation or any other stream processing |
| Creating, updating and removing the infrastructure | Creating MSK clusters, VPCs or cloud accounts |
| Delivering events, with mapping, retries and dead-lettering | Receiving vendor webhooks |
| | Long-term event storage |

## Principles

- The core knows nothing about any cloud. Cloud settings live under `with:`, and only the named module reads them.
- YAML and the live resources are the only inputs. There is no state file.
- Work that doesn't call a cloud is a plain function over plain data. API calls live in small handlers at the edge.
- Modules satisfy interfaces and share code by calling functions.

## The language

A deployment is one directory with one bus.

```text
broker/
  bus.yml
  sources/<name>.yml
  destinations/<name>.yml
  subscriptions/<name>.yml
```

```yaml
# bus.yml
bus:
  name: prod
  driver: kinesis
  retention: 7d
  with:
    region: ap-southeast-2
```

```yaml
# sources/billing.yml
source:
  name: billing
  description: The billing service.
  driver: aws-iam
  with:
    role_arn: arn:aws:iam::111111111111:role/billing
  events:
  - type: invoice_paid
    description: A customer paid an invoice.
```

```yaml
# destinations/crm.yml
destination:
  name: crm
  description: The CRM's events API.
  driver: http
  with:
    url: https://crm.example.com/events
    auth:
      header: Api-Key
      secret: aws-secretsmanager:crm/api-key
```

```yaml
# subscriptions/crm-invoice-paid.yml
subscription:
  name: crm-invoice-paid
  description: Puts paid invoices on the customer's timeline.
  source: billing
  events: [invoice_paid]
  destination: crm
  ordered: true
  attempts: 5
  payload:
    email: $.data.customer.email
    event_name: invoice_paid
  labels:
    owner: lifecycle
```

| Field | On | Meaning |
|---|---|---|
| `name` | all | Lowercase letters, digits and single hyphens. Matches the filename, except in `bus.yml`, where it names the deployment (20 characters at most) |
| `driver`, `with` | bus, source, destination | The module, and the settings only that module reads |
| `enabled` | source, destination, subscription | `false` stops publishing and delivery for the item and for subscriptions that use it. Streams, topics and dead-letter queues stay, so their events are kept |
| `labels` | all | Free-form pairs, copied to cloud tags where the service supports them. busker doesn't interpret them. Keys starting `busker:` or `busker-` are reserved |
| `retention` | bus | Whole days the bus keeps events for replay. Defaults to `7d`. Each module validates its own range |
| `events` | source | The event types this source publishes |
| `source`, `events` | subscription | What to deliver. `*` in `source` means each declared source, and `*` in `events` means no type filter |
| `ordered` | subscription | `true` delivers events with the same `source` and `subject` in the order they were published. Defaults to `false`. `busker check` fails if the bus can't do it |
| `attempts` | subscription | Deliveries to try before dead-lettering. Defaults to 5 |
| `payload` | subscription | The delivered body. Values starting `$.` are dot paths into the event, and other values are literals. A path that finds nothing leaves its field out. Omit `payload` to deliver the whole event |

### Source drivers

A source driver answers one question: which identity may publish as this source? The built-in ones are `aws-iam` and `gcp-service-account`.

A webhook receiver fits the same model. Give its identity to each vendor source it publishes for, and it needs no special support.

## The event

Events are [CloudEvents 1.0](https://cloudevents.io) in JSON. Any system can publish using its own language's cloud SDK, because the message format is the interface. `busker.Publisher` is a Go convenience over it.

| Attribute | Required | Meaning |
|---|---|---|
| `id` | yes | Unique per source. Consumers use it to spot duplicates |
| `source` | yes | The source's `name` |
| `type` | yes | One of the source's declared event types |
| `subject` | yes | What the event is about, such as an invoice ID. It's the ordering key |
| `time` | yes | When it happened |
| `data` | yes | The body |
| `datacontenttype` | no | Always JSON for now, so `application/json` |

`Publisher` keeps events with the same subject in the order you give them. If the bus refuses one, those behind it wait, and if it runs out of retries they aren't sent.

The message body is the full JSON event on each bus. Routing fields are repeated wherever the bus can filter on them:

| Bus | `source` and `type` | `subject` |
|---|---|---|
| EventBridge | Metadata `ce-source` and `ce-type` | Event group |
| Pub/Sub | Attributes `ce-source` and `ce-type` | Ordering key |
| Kinesis | In the body only, which Lambda can filter on | Partition key |
| MSK | Headers `ce_source` and `ce_type` | Record key |

On EventBridge, AWS checks the metadata against the publisher's permissions, but not the body. It refuses a whole batch if any event in it fails the check. Each subscriber therefore filters on both, and an event whose body names a different source isn't delivered.

## What each bus guarantees

These hold on each bus, and the conformance suite tests them:

- Events are delivered at least once, so a consumer can see duplicates.
- A subscription receives only the sources and types it names.
- The identity given to a source can't publish as another source. An administrator with broad access to the account still can.
- An event that uses up its attempts is recorded in a dead-letter queue belonging to its subscription.
- A slow or failing destination doesn't hold up other subscriptions.
- A new or re-enabled subscription starts with events published from then on. It doesn't catch up on older ones.

On EventBridge, the dead-letter record gives the event's `source` and `id` and says why it failed. The event itself stays on the bus until retention ends. On the other buses the queue holds the event.

Some features depend on the bus, so each is a named capability:

| Capability | EventBridge | Pub/Sub | Kinesis | MSK |
|---|---|---|---|---|
| `ordering` | yes | yes | yes | yes |
| `rate-limit` | yes | no | no | no |

An event that is dead-lettered drops out of its order, and the events behind it carry on. While it's being retried, an ordered subscription may hold up its other events too: EventBridge [holds all of them](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-custom-bus-ordering.html), and the others hold a partition.

`rate-limit` means the bus honours `max_per_second` on an `http` destination. Setting it on a bus without this capability fails `busker check`.

## Architecture

```text
YAML -> Broker -> Routes -> Resources -> Plan -> cloud
        parse    compile    module       diff   apply
```

Only two steps touch a cloud: reading what exists, just before the diff, and applying the plan.

### Module interfaces

```go
type Module interface {
	Describe() Description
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

// Consumer is for buses that can't deliver events themselves.
type Consumer interface {
	Consume(ctx context.Context, r Route, deliver DeliverFunc) error
}
```

- `Describe` returns the config struct for `with:`, the capabilities a bus has, and the principals and ports it accepts. busker decodes `with:` strictly into that struct, so a misspelt key is an error.
- `Principal` and `Endpoint` are computed from config alone, so `busker check` works offline.
- `Plan` covers removal too. `busker destroy` passes the same broker with `Teardown` set, which tells the module to want nothing.
- How a module implements `Plan` and `Apply` is its own business. It can use the toolkit below, CloudFormation, Pulumi or its own code.

### Principals and ports

Modules don't know about each other. A source yields a **principal** and a destination yields an **endpoint** on a **port**. The bus says which kinds of each it accepts, and `busker check` rejects a pair that doesn't match.

| | EventBridge | Pub/Sub | Kinesis | MSK |
|---|---|---|---|---|
| Principal `aws-iam` | yes | no | yes | same account only |
| Principal `gcp-service-account` | no | yes | no | no |
| Port `http` | yes | worker | worker | worker |
| Port `aws-sqs` | yes | no | worker | worker |
| Port `aws-firehose` | yes | no | worker | worker |

`http` is the one port that works on all four. The built-in destinations are `http`, `aws-sqs` and `aws-firehose`.

### Writing a module

A module is a Go package that registers itself:

```go
package nats

import "github.com/henryupton/busker"

func init() { busker.RegisterBus("nats", Bus{}) }
```

To use it, build your own busker:

```go
package main

import (
	_ "github.com/acme/busker-nats"
	_ "github.com/henryupton/busker/modules" // the built-ins
	"github.com/henryupton/busker/cli"
)

func main() { cli.Main() }
```

The built-in modules register the same way, and the standard binary is this file without the first import. A module that doesn't match the interfaces fails to compile.

## Resource management

### Ownership

busker needs to tell its own resources from everyone else's, because that's how it finds resources whose YAML has been deleted.

```text
name:  busker-<deployment>--<item>
tag:   busker:deployment = <deployment>
```

- Names can't contain a double hyphen, so deployment `prod` can't match resources belonging to `prod-eu`.
- Names that are too long for a service keep the prefix and end in a short hash.
- GCP label keys can't contain a colon, so the label there is `busker-deployment`.
- Some resources can't be tagged, such as EventBridge connections. The name alone marks those.
- busker only creates kinds of resource it can list later. For example, it grants publish rights with a named IAM policy attached to the role, because AWS can't search for inline policies.
- If a resource has the right name but the wrong tag, busker stops with an error and leaves it alone.

### The reconcile toolkit

The `reconcile` package is optional for module authors, and the four built-in buses use it.

```go
type Resource struct {
	Kind      string
	Name      string
	Spec      map[string]any
	Fixed     []string // spec fields that can't change in place
	HoldsData bool
}

type Handler interface {
	List(ctx context.Context, deployment string) ([]Resource, error)
	Create(ctx context.Context, desired Resource) error
	Update(ctx context.Context, live, desired Resource) error
	Delete(ctx context.Context, live Resource) error
}

func Diff(desired, live []Resource) Plan
```

- `Diff` compares only the fields busker declares, so defaults the cloud fills in don't show up as changes.
- Settings that aren't in the YAML, such as a subscriber's batch size, are checked too. If someone has changed one, the plan shows it as `drift` and an apply puts it back.
- When a field in `Fixed` changes, the plan shows a replacement.
- Create accepts "already exists" when the live resource matches. Some APIs lag: MSK's topic API can be [about a minute behind](https://docs.aws.amazon.com/msk/latest/developerguide/msk-topic-operations-information.html).

### Applying

busker creates and updates destinations first and then the bus. It deletes in the opposite order, so a rule goes before the queue it points at. To do that it splits each plan and calls `Apply` once for each half. If an apply fails, it reports what was done, and running it again carries on from there.

**An apply waits for the cloud to catch up.** List APIs can take a minute to show something new, and busker can't plan around or destroy what it can't see. `reconcile.Settle` waits until each changed resource is listed and reads back as it was written.

**Deleting events needs a flag.** busker refuses to delete or replace a resource that holds events (a bus, stream, topic or dead-letter queue) unless you pass `--allow-data-loss`. An empty dead-letter queue doesn't count, provided the service can report that it's empty.

**There is no lock.** Two applies to one deployment at the same time can conflict, so run applies from one CI job with a concurrency group.

### Changing bus

Changing `driver:` in an existing `bus.yml` isn't the way to move to another bus, because publishers have to move too. Do this instead:

1. Create a second directory with the new driver and a new `name`, then apply it.
1. Move each source over to the new bus.
1. Run `busker destroy` on the old directory once its dead-letter queues are empty.

If someone does change `driver:` in place, busker looks for leftovers using whatever credentials are present and lists what it finds. It can't promise to find all of them, because the old region, project or cluster setting has gone from the YAML.

### Secrets

YAML holds a reference to a secret, such as `aws-secretsmanager:crm/api-key`. Secret values don't appear in plans, logs or the worker's routing file.

The worker reads secrets when it runs. EventBridge needs the value copied into a connection and [doesn't return it](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_DescribeConnection.html), so busker records the secret's version ID on the connection and updates the connection when that changes.

## The delivery worker

EventBridge delivers events itself. The other three buses need something to read events and send them on, which is `busker worker`: the same binary, running on Lambda for Kinesis and MSK, and on Cloud Run for Pub/Sub.

The job is split in two:

- The bus module's `Consume` reads events and passes each one to `deliver`. If `deliver` returns an error, `Consume` writes the event to the dead-letter queue and moves on.
- busker's `deliver` applies the `payload` mapping, sends the event and retries with backoff until `attempts` runs out.

If the write to the dead-letter queue also fails, the worker reports a failure to the platform, which redelivers the batch. Order is kept, and the event isn't lost.

- **One worker per subscription.** A failing destination holds up only its own subscription.
- **Routing is compiled in advance.** Each worker gets one JSON route and doesn't read the YAML.
- **The source is checked.** An event whose `source` doesn't match the stream or topic it arrived on is dead-lettered.

`busker apply` uploads the worker. The standard binary downloads the matching Linux build from the GitHub release and checks its checksum, or uses the published container image on Cloud Run. A custom build supplies its own with `--worker-binary`, or `worker_image` under `with:`.

## The built-in buses

| | EventBridge | Pub/Sub | Kinesis | MSK |
|---|---|---|---|---|
| **Per deployment** | Bus, with a resource policy for publishers in other accounts | none | none | none |
| **Per source** | Publish policy on the source's role, limited to its `source` | Topic with a publish grant | Stream with a resource policy | Topic, and a policy on the publisher's role |
| **Per subscription** | Subscriber per source, delivery role, dead-letter queue. Each `http` destination adds a connection and an API destination | Subscription per source, dead-letter topic, Cloud Run worker | Lambda worker, event source mapping per source, dead-letter queue | Same as Kinesis |
| **Replay from** | Bus retention | Topic retention | Stream retention | Topic retention |

Kinesis, MSK and Pub/Sub get a stream or topic per source because their publish permissions stop at that level. Kinesis charges for each stream, so many small sources cost more there.

### Limits to know about

- **EventBridge:** the module uses the [Custom Event Bus](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-custom-bus-what-is.html) that AWS released in September 2026, which has ordering and retention built in. AWS now calls the older rules-and-targets bus "Classic", and busker doesn't support it. The new bus isn't in [every Region](https://docs.aws.amazon.com/eventbridge/latest/userguide/feature-availability.html).
- **EventBridge settings:** `with:` needs `region` and `account_id`. busker stops if your credentials belong to another account.
- **EventBridge bus quota:** an account can have [five buses per Region](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-quota.html) until you ask AWS for more, and each deployment uses one.
- **EventBridge sizes:** a subscription's filter can be 4,096 bytes and its converted `payload` 8,192 characters. `busker check` enforces both.
- **EventBridge changes:** AWS can't change a subscriber's destination or ordering in place. busker creates the new subscriber before deleting the old one, so events published during the change aren't missed, though some can arrive twice. An event the old subscriber was still retrying isn't delivered. It stays on the bus until retention ends.
- **EventBridge ordering to a queue:** an ordered subscription to `aws-sqs` needs a FIFO queue, which `busker check` enforces.
- **Publishers in another AWS account:** their account must also allow the role to publish. busker prints the policy they need.
- **Kinesis:** each shard allows [five reads a second](https://docs.aws.amazon.com/streams/latest/dev/kinesis-record-processor-additional-considerations.html), shared between its readers. `busker check` allows five subscriptions per source, or up to 20 with `enhanced_fan_out: true`.
- **MSK:** you bring a provisioned cluster running [Kafka 3.6 or later](https://docs.aws.amazon.com/msk/latest/developerguide/msk-topic-operations-information.html) with IAM authentication. MSK Serverless isn't supported, because AWS's topic API doesn't cover it. Lambda also needs a network path from the cluster's VPC.
- **MSK worker crashes:** the worker handles its own delivery failures, but a crash or timeout is retried by Lambda. Limiting those retries needs [provisioned pollers](https://docs.aws.amazon.com/lambda/latest/dg/kafka-retry-configurations.html), so the module turns them on.
- **Pub/Sub:** push delivery can only authenticate with [Google-signed tokens](https://docs.cloud.google.com/pubsub/docs/authenticate-push-subscriptions), so events go through the worker, which can send an API key.

## Commands

| Command | Does |
|---|---|
| `busker check <dir>` | Validates the YAML, references, principals, ports and capabilities. Works offline |
| `busker plan <dir>` | Shows what would change |
| `busker apply <dir>` | Plans, asks for confirmation, then applies. `--yes` skips the question |
| `busker destroy <dir>` | Removes everything the deployment owns. Needs `--allow-data-loss` if anything holds events |
| `busker publish <dir> --source --type --subject --data` | Publishes one event, for testing |
| `busker topology <dir> --out` | Writes the HTML map of sources, destinations and subscriptions |
| `busker schema` | Prints JSON Schema for editors, including the config of each compiled-in module |
| `busker worker` | Runs the delivery worker. The platform calls this |

## Testing

- **Pure steps** (parse, compile, resources, diff) are tested against saved expected output, with no credentials.
- **The conformance suite** deploys a temporary broker to a real account and checks each guarantee above: publish, filter, map, deliver, retry, dead-letter, publish as someone else, change, and destroy. It then checks nothing is left behind. Module authors import it and run it against their own bus.

## Repository layout

```text
busker.go              public types, interfaces and registration
cli/                   commands
reconcile/             the optional toolkit
conformance/           the suite any bus module can run
internal/config/       YAML to Broker
internal/deliver/      mapping, sending and retries
internal/topology/     the HTML map
modules/bus/           eventbridge, pubsub, kinesis, msk
modules/destination/   http, awssqs, awsfirehose
modules/source/        awsiam, gcpserviceaccount
cmd/busker/            the standard binary
```

## Delivery order

| Release | Contents |
|---|---|
| `v0.2.0` | Core, commands, `reconcile`, conformance suite, EventBridge, `http` and `aws-sqs` |
| `v0.3.0` | Pub/Sub and the worker on Cloud Run |
| `v0.4.0` | Kinesis, the worker on Lambda, `aws-firehose` |
| `v0.5.0` | MSK |

The module interfaces can change until `v0.3.0`, when two very different buses have passed the same suite. Pub/Sub comes second so that a wrong assumption shows up early.

The Python package and Terraform modules are removed in `v0.2.0`. The topology page and the example carry over.

## Decisions

| Decision | Chosen | Turned down |
|---|---|---|
| Message format | CloudEvents, because libraries exist in most languages | The `v0.1.0` field names |
| `owner`, `tier` and `escalation` | Free-form `labels`, because each organisation has its own rules | `owner` as a required field |
| Kinesis streams | One per source, so a source can't publish as another | One shared stream, which is cheaper but can't enforce that |
| MSK publishers | Same AWS account only at first, because access from other accounts means editing a policy on a cluster busker doesn't own | Other accounts from the start |
| External modules | Go packages compiled into your own busker | Executables speaking JSON, and RPC plugins |
