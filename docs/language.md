# The language

A broker is one directory with one bus. Each file holds one item, and its `name` matches the filename.

```text
broker/
  bus.yml                      which bus to use
  sources/<name>.yml           who may publish, and which events
  destinations/<name>.yml      where events can be delivered
  subscriptions/<name>.yml     which events go where
```

`busker check broker` finds mistakes without calling a cloud. Unknown keys are errors.

## Fields every file can have

| Field | Meaning |
|---|---|
| `name` | Required. Lowercase letters, digits and single hyphens |
| `description` | What the item is, for people reading the file |
| `labels` | Free-form pairs, copied to cloud tags where the service supports them. Keys starting `busker:` or `busker-` are reserved |

## Bus

```yaml
# bus.yml
bus:
  name: prod
  driver: eventbridge
  retention: 7d
  with:
    region: ap-southeast-2
    account_id: "111111111111"
```

| Field | Meaning |
|---|---|
| `name` | Names the deployment, so it's part of each resource's name. 20 characters at most, and it doesn't need to match a filename |
| `driver` | Required. The bus module. `eventbridge`, `kinesis`, `pubsub` and `msk` ship today |
| `retention` | Whole days the bus keeps events for replay. Defaults to `7d` |
| `with` | The driver's own settings. See [EventBridge](eventbridge.md#settings), [Kinesis](kinesis.md#settings), [Pub/Sub](pubsub.md#settings) or [MSK](msk.md#settings) |

Changing `name` creates a second deployment and leaves the first one running. Run `busker destroy` before you rename it.

## Sources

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

| Field | Meaning |
|---|---|
| `driver`, `with` | Required. The identity that may publish as this source |
| `events` | Required. The event types this source publishes. A subscription can only name types listed here |
| `enabled` | `false` takes away the right to publish, and pauses subscriptions that only use this source. Defaults to `true` |

| Driver | `with` | Who can publish | Works with |
|---|---|---|---|
| `aws-iam` | `role_arn` (required) | An AWS IAM role you already have | EventBridge, Kinesis |
| `gcp-service-account` | `email` (required) | A Google Cloud service account you already have | Pub/Sub |

Two sources can share an identity. A webhook receiver, for example, publishes as each vendor it handles.

## Destinations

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

| Field | Meaning |
|---|---|
| `driver`, `with` | Required. Where events go, and how to get in |
| `enabled` | `false` pauses each subscription that delivers here. Defaults to `true` |

| Driver | `with` | Delivers to | Works with |
|---|---|---|---|
| `http` | `url` (required), `auth`, `max_per_second` | An HTTPS endpoint, as a POST | Each bus |
| `aws-sqs` | `arn` (required) | An SQS queue you already have | EventBridge, Kinesis |

- `auth` sends a secret in a request header. `header` is its name, and `secret` says where the value is kept. Never put the value in YAML.
- A secret starts `aws-secretsmanager:` on EventBridge and Kinesis, and `gcp-secretmanager:` on Pub/Sub. Its name follows.
- `max_per_second` slows delivery down to what the endpoint can take. The bus must have the [`rate-limit` capability](design.md#what-each-bus-guarantees).

## Subscriptions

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

| Field | Meaning |
|---|---|
| `source` | Required. A source's name, or `"*"` for each declared source |
| `events` | Required. A list of event types, or `"*"` for all of them |
| `destination` | Required. A destination's name |
| `enabled` | `false` pauses the subscription. Defaults to `true` |
| `ordered` | `true` delivers events with the same `source` and `subject` in the order they were published. Defaults to `false` |
| `attempts` | How many times to try a delivery before dead-lettering the event, from 1 to 100. Defaults to 5 |
| `payload` | The body to deliver. Without it, the whole event is delivered |

A new or re-enabled subscription starts with events published from then on. It doesn't deliver what it missed.

### Payload

`payload` is a flat set of fields. A value starting `$.` is a dot path into the event, and anything else is a literal.

| Value | Delivers |
|---|---|
| `$.id` | The event's ID |
| `$.data.customer.email` | A value from inside `data`, with its own type kept |
| `$.data.nothing_here` | Leaves the field out, because the path finds nothing |
| `invoice_paid`, `5`, `true` | The literal |

Paths can use letters, digits, underscores and hyphens. They can't do any calculation, so put that logic in the service that receives the event.

A path through a list reads each item, so `$.data.lines.sku` gives a list of each line's `sku`. If only one item has it, you get that value on its own and not a list. To avoid the difference, deliver the whole list with `$.data.lines`.

### Dead letters

Each subscription has its own dead-letter queue. An event goes there after its last attempt fails, and the events behind it carry on.

## The event

Events are [CloudEvents 1.0](https://cloudevents.io) in JSON. Any language can publish one, because the message format is the interface.

```json
{
  "specversion": "1.0",
  "id": "8f14e45f-ceea-467f-9d2b-3c1f1d9a7b10",
  "source": "billing",
  "type": "invoice_paid",
  "subject": "inv-1",
  "time": "2026-12-24T01:30:00Z",
  "data": {"customer": {"email": "sam@example.com"}, "amount": 42.5}
}
```

| Attribute | Meaning |
|---|---|
| `specversion` | Always `1.0` |
| `id` | Unique for each source. Consumers use it to spot duplicates |
| `source` | The source's `name` |
| `type` | One of the source's declared event types |
| `subject` | What the event is about, such as an invoice ID. Ordered subscriptions keep events with the same subject in order |
| `time` | When it happened |
| `data` | The event itself, as JSON |

Each attribute is required. `datacontenttype` is optional, and can only be `application/json`.

Delivery is at least once, so a consumer can see the same event twice. How to publish depends on the bus: see [EventBridge](eventbridge.md#publishing), [Kinesis](kinesis.md#publishing), [Pub/Sub](pubsub.md#publishing) or [MSK](msk.md#publishing).

## Editor support

`busker schema` prints a JSON Schema for each kind of file. It includes the settings of each module built into your `busker`.

```bash
mkdir -p .busker
for kind in bus source destination subscription; do busker schema $kind > .busker/$kind.json; done
```

In VS Code with the [YAML extension](https://marketplace.visualstudio.com/items?itemName=redhat.vscode-yaml), add this to `.vscode/settings.json`:

```json
{
  "yaml.schemas": {
    ".busker/bus.json": "broker/bus.yml",
    ".busker/source.json": "broker/sources/*.yml",
    ".busker/destination.json": "broker/destinations/*.yml",
    ".busker/subscription.json": "broker/subscriptions/*.yml"
  }
}
```

An editor checks one file at a time. References between files need `busker check`.
