# busker design

**Status:** the core and the four built-in buses work. The `aws-firehose` destination is [planned](#delivery-order).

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

A deployment is one directory with one bus: a `bus.yml`, and a file for each source, destination and subscription. [The language](language.md) describes each field.

- `driver` picks a module, and `with` holds settings that only that module reads.
- `labels` are free-form. busker copies them to cloud tags and doesn't interpret them.
- Turning an item off keeps its streams, topics and dead-letter queues, so their events are kept.
- `busker check` fails if a subscription asks for something the bus can't do, such as `ordered`.

A source driver answers one question: which identity may publish as this source? The built-in ones are `aws-iam` and `gcp-service-account`. A webhook receiver fits the same model. Give its identity to each vendor source it publishes for, and it needs no special support.

## The event

Events are [CloudEvents 1.0](https://cloudevents.io) in JSON, with [these attributes](language.md#the-event). Any system can publish using its own language's cloud SDK, because the message format is the interface. `busker.Publisher` is a Go convenience over it.

`Publisher` keeps events with the same subject in the order you give them. If the bus refuses one, those behind it wait, and if it runs out of retries they aren't sent.

The message body is the full JSON event on each bus. Routing fields are repeated wherever the bus can filter on them:

| Bus | `source` and `type` | `subject` |
|---|---|---|
| EventBridge | Metadata `ce-source` and `ce-type` | Event group |
| Pub/Sub | In the body only, and busker's worker filters on them | Ordering key |
| Kinesis | In the body only, which Lambda can filter on | Partition key |
| MSK | In the body only, because Lambda can't filter on a header | Record key |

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

An event that is dead-lettered drops out of its order, and the events behind it carry on. While it's being retried, an ordered subscription may hold up its other events too: EventBridge [holds all of them](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-custom-bus-ordering.html), Kinesis and MSK hold a partition, and Pub/Sub holds only events with the same subject.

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
	Consume(ctx context.Context, b Broker, deliver DeliverFunc) error
}

// Sender delivers to one kind of port, for a bus that's a Consumer.
type Sender interface {
	Send(ctx context.Context, to Endpoint, secret string, m Message) error
}

// SecretStore reads secrets for a bus that's a Consumer.
type SecretStore interface {
	Secret(ctx context.Context, name string) (string, error)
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

A module is a Go package that registers itself, and a custom busker is a `main.go` that imports it. The built-in modules register the same way. A module that doesn't match the interfaces fails to compile. See [Writing a module](modules.md).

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
- Some resources can't be tagged, such as EventBridge connections. The name alone marks those. A Google service account can't be labelled either, so its description says which deployment it belongs to.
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

- The bus module's `Consume` reads events and passes each one to `deliver`. If `deliver` gives up on an event, `Consume` writes it to the dead-letter queue and moves on.
- busker's `deliver` applies the `payload` mapping, sends the event and retries with backoff until `attempts` runs out. It sends with the `Sender` registered for the destination's port.

If the write to the dead-letter queue also fails, the worker reports a failure to the platform, which redelivers from that event. Order is kept, and the event isn't lost. On MSK, Lambda stops after 100 tries and [keeps the batch in a topic](msk.md#when-the-function-crashes).

- **One worker per deployment.** Lambda and Cloud Run handle each subscription separately and run as many copies of the worker as they need, so a failing destination holds up only its own subscription. The cost of sharing one worker is that it can read every destination's secret.
- **Routing is compiled in advance.** The worker gets a JSON file with the routes that are turned on, and doesn't read the YAML.
- **The source is checked.** An event whose `source` doesn't match the stream or topic it arrived on is dropped, as it is on EventBridge.
- **Time is checked.** The worker doesn't start an event unless this run has time for it to use up its attempts. Otherwise a slow destination could restart one event forever.

`busker apply` uploads the worker. On Linux that's the busker that's running. Elsewhere it's the Linux build from the matching GitHub release, checked against its checksum. A custom build passes its own with `--worker-binary`. Cloud Run needs a container image, so busker builds one from that file and uploads it.

## The built-in buses

| | EventBridge | Pub/Sub | Kinesis | MSK |
|---|---|---|---|---|
| **Per deployment** | Bus, with a resource policy for publishers in other accounts | Cloud Run worker, with its service account and image repository | Lambda worker, with its role and log group | Same as Kinesis, and a topic for batches that crash the worker. You bring the cluster |
| **Per source** | Publish policy on the source's role, limited to its `source` | Topic with a publish grant | Stream with a resource policy | Topic, and a policy on the publisher's role |
| **Per subscription** | Subscriber per source, delivery role, dead-letter queue. Each `http` destination adds a connection and an API destination | Push subscription per source, dead-letter topic and subscription | Stream consumer and event source mapping per source, dead-letter queue | Event source mapping per source, function alias, dead-letter queue |
| **Replay from** | Bus retention | Topic retention | Stream retention | Topic retention |

Kinesis, MSK and Pub/Sub get a stream or topic per source because their publish permissions stop at that level. Kinesis charges for each stream, so many small sources cost more there.

### Limits to know about

- **EventBridge:** see [its own page](eventbridge.md#limits).
- **Kinesis:** see [its own page](kinesis.md#limits).
- **Pub/Sub:** see [its own page](pubsub.md#limits).
- **MSK:** see [its own page](msk.md#limits).

## Commands

| Command | Does |
|---|---|
| `busker check <dir>` | Validates the YAML, references, principals, ports and capabilities. Works offline |
| `busker plan <dir>` | Shows what would change |
| `busker apply <dir>` | Plans, asks for confirmation, then applies. `--yes` skips the question |
| `busker destroy <dir>` | Removes everything the deployment owns. Needs `--allow-data-loss` if anything holds events |
| `busker publish <dir> --source --type --subject --data` | Publishes one event, for testing |
| `busker topology <dir> --out` | Writes the HTML map of sources, destinations and subscriptions |
| `busker schema <kind>` | Prints JSON Schema for editors, including the config of each compiled-in module |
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
internal/config/       reads the YAML
internal/compile/      YAML to Broker
internal/engine/       plans and applies across modules
internal/deliver/      mapping, sending and retries
internal/worker/       finds the build of busker to deploy
internal/publish/      batching for publishers
internal/topology/     the HTML map
internal/schema/       JSON Schema for editors
modules/bus/           eventbridge, pubsub, kinesis, msk
modules/destination/   http, awssqs, awsfirehose
modules/source/        awsiam, gcpserviceaccount
modules/secret/        awssecretsmanager, gcpsecretmanager
cmd/busker/            the standard binary
```

## Delivery order

| Release | Contents |
|---|---|
| `v0.2.0` | Core, commands, `reconcile`, conformance suite, EventBridge, `http` and `aws-sqs` |
| `v0.3.0` | Kinesis, and the worker on Lambda |
| `v0.4.0` | Pub/Sub, and the worker on Cloud Run |
| `v0.5.0` | MSK |
| Later | `aws-firehose` |

The module interfaces can change until `v1.0.0`.

## Decisions

| Decision | Chosen | Turned down |
|---|---|---|
| Message format | CloudEvents, because libraries exist in most languages | The `v0.1.0` field names |
| `owner`, `tier` and `escalation` | Free-form `labels`, because each organisation has its own rules | `owner` as a required field |
| Kinesis streams | One per source, so a source can't publish as another | One shared stream, which is cheaper but can't enforce that |
| Kinesis delivery | busker's own worker on Lambda | EventBridge Pipes, which doesn't escape quotes in mapped values, can't leave out a missing field, and doesn't dead-letter an event if it can't reach the destination |
| Pub/Sub delivery | busker's own worker on Cloud Run, because Pub/Sub can only send [Google's own tokens](https://docs.cloud.google.com/pubsub/docs/authenticate-push-subscriptions) and can't map a payload | Pub/Sub calling each destination itself |
| Pub/Sub event types | The worker leaves out types a subscription doesn't want | Pub/Sub's own filters, which can't be changed once a subscription exists |
| The Cloud Run image | busker builds it, so nobody needs Docker or a build service | A public image, which couldn't include your own modules |
| MSK subscriptions | One Lambda function with an alias for each, because a Kafka batch doesn't say which subscription it's for | A function for each subscription |
| MSK pollers | Always on, so that a batch that keeps crashing the worker is given up on, and the cluster's network needs no route out | On demand, which costs nothing when idle but retries a crash until the events expire |
| MSK publishers | Same AWS account only at first, because access from other accounts means editing a policy on a cluster busker doesn't own | Other accounts from the start |
| External modules | Go packages compiled into your own busker | Executables speaking JSON, and RPC plugins |
