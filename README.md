# busker

Declarative event routing on Amazon EventBridge. You describe who publishes events, where they can be delivered and which events go where, one small YAML file per item, and two Terraform modules compile that into an EventBridge bus, publish permissions, rules, API destinations and dead-letter queues.

```yaml
# broker/subscriptions/crm-payment-failed.yml
subscription:
  name: crm-payment-failed
  description: Tell the CRM about failed payments so dunning emails go out quickly.
  owner: lifecycle
  tier: 2
  source: stripe
  events: [invoice.payment_failed]
  destination: crm
  payload:
    email: $.payload.data.object.customer_email
    eventName: payment_failed
```

A subscription file like this one needs no AWS knowledge to write, because the destination file already holds the endpoint and credentials.

## What ships

| Piece | Path | Does |
|---|---|---|
| Config module | `modules/config` | Reads a broker directory, drops disabled items, compiles payload reshapes into EventBridge input transformers |
| Bus module | `modules/bus` | Creates the bus, a 30-day archive, publish policies, API destinations, subscription rules, DLQs and landing rules |
| JSON Schemas | `src/busker/schemas` | One per file kind, for editors and CI |
| `busker` CLI | `src/busker` | Validates a broker directory, renders a topology page, exports what the landing leg expects |

## Install

Terraform 1.6 or later and the AWS provider 5.x. Call the modules by git ref:

```hcl
module "config" {
  source           = "git::https://github.com/henryupton/busker.git//modules/config?ref=v0.1.0"
  source_directory = "${path.module}/broker"
  bus_name         = "events"
}

module "bus" {
  source = "git::https://github.com/henryupton/busker.git//modules/bus?ref=v0.1.0"

  name                      = "events"
  aws_account_id            = data.aws_caller_identity.current.account_id
  producers                 = module.config.producers
  destinations              = module.config.destinations
  subscriptions             = module.config.subscriptions
  subscription_transformers = module.config.subscription_transformers
}
```

The CLI needs Python 3.11 or later:

```bash
pip install busker-events
```

`examples/basic` is a complete working setup.

## The broker directory

```text
broker/
  producers/       who may publish, and the events each one publishes
  destinations/    reusable delivery endpoints, with their credentials
  subscriptions/   which producer's events go to which destination
```

Each file holds one item, and its `name` must match the filename. Every item takes `enabled: false`, which switches it off without deleting it. Disabling a producer or destination pauses every subscription through it. The full grammar is in [docs/grammar.md](docs/grammar.md).

Every event on the bus has the same six-field envelope: `id`, `source`, `event_type`, `entity_id`, `occurred_at` and `payload`. EventBridge carries it as the event `detail`, with `source` and `event_type` as the EventBridge source and detail-type.

## CLI

| Command | Does |
|---|---|
| `busker check broker/` | Validates every file against its schema, then checks names match filenames and subscriptions point at real producers, events and destinations. Exits 1 on any problem. |
| `busker check broker/ --registry-dir events/` | Also requires every `registry_ref` to name a file in the registry directory, and every `iam` producer's events to carry one |
| `busker topology broker/ --out topology.html` | Writes a single self-contained HTML page showing producers, destinations and the subscriptions between them |
| `busker landing-tables broker/` | Prints the landing tables the bus module expects in `landing_targets`, as JSON |
| `busker landing-maps broker/` | Prints the column reshape for each landing table whose emit declares `columns`, as JSON |

Run `busker check` in CI. The config module trusts the files it reads and doesn't repeat these checks.

## What you supply

busker routes events. It doesn't run anything that receives or stores them.

- **Webhook receiver.** A `webhook_receiver` producer is a vendor that can only send webhooks. You run the receiver that verifies the vendor's signature and calls `PutEvents`. Pass its IAM role name in `proxy_publisher_role_names`, and feed it the config module's `proxy_publish` output, which lists the event types it may republish.
- **Landing streams.** A `warehouse` destination creates one rule per landing table. You build the Firehose stream for each table and pass the ARNs in `landing_targets`, keyed like the config module's `landing_tables` output.
- **Secrets.** An `api` destination reads its key from Secrets Manager when Terraform plans, so the secret must exist before you enable the destination.

## What compiles

The grammar names more producer and destination types than the bus module builds. Using one that isn't built fails at plan time with a message naming it.

| Kind | Built | Reserved |
|---|---|---|
| `publish.via` | `iam`, `webhook_receiver` | `api_endpoint`, `aws_service` |
| `destination.type` | `api`, `warehouse` | `lambda`, `sqs`, `sqs_batch`, `firehose`, `kinesis` |
| `auth.kind` | `api_key` | `basic`, `oauth_client_credentials` |

## Licence

MIT. The topology page bundles [D3](https://d3js.org), which is ISC-licensed.
