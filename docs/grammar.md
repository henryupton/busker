# Grammar

Three file kinds, one item per file. The JSON Schemas in [`src/busker/schemas`](../src/busker/schemas) are the full definition, including every field's description; this page is the quick reference.

## Producers

`broker/producers/<name>.yml`. A producer is a system allowed to publish onto the bus, plus the catalogue of events it publishes.

```yaml
producer:
  name: billing
  description: The billing service, publishing directly with PutEvents.
  publish:
    via: iam
    account_id: "111111111111"
    role_arn: arn:aws:iam::111111111111:role/billing-publisher
  emits:
  - event: invoice_paid
    lane: bus
    description: A customer paid an invoice.
```

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | Snake_case. Stamped as the envelope `source` on every event this producer publishes |
| `description` | yes | What the producer is and how its events reach the bus |
| `enabled` | no | `false` revokes publish rights and pauses subscriptions naming it. Defaults to `true` |
| `publish.via` | yes | `iam` or `webhook_receiver` (see below) |
| `emits` | yes | The event catalogue. Only these event types reach the bus |

`publish.via: iam` is a system calling `PutEvents` from its own AWS account. It needs `account_id` and `role_arn`. The bus policy lets that role publish only events whose source is this producer's name, so one producer can't impersonate another.

`publish.via: webhook_receiver` is a vendor that only sends webhooks, proxied by a receiver you run. It needs `webhook_source`, the name of the vendor's feed, which also names its landing tables. An optional `auth` block (`scheme`, `header`, `secret_arn`) tells the receiver how to verify the vendor.

### Emits

| Field | Required | Meaning |
|---|---|---|
| `event` | yes | The envelope `event_type`. Keep vendor names verbatim (`invoice.payment_failed`). `*` means every type not named elsewhere, and is allowed only on the `bulk` lane |
| `lane` | yes | `bus` is routable to any subscriber. `bulk` goes straight to landing with no routing. `stream` is an ordered partitioned stream |
| `description` | yes | One sentence, past tense: the fact the event records |
| `registry_ref` | no | Name of a file in your event registry. Checked by `busker check --registry-dir` |
| `table` | no | Lands this event in a shared table instead of its own per-event table |
| `columns` | no | Landing columns filled from `$.` paths into the envelope. Not allowed with a shared `table` |

A bus-lane event lands in `<landing source>.<table>`. The landing source is the `webhook_source` for proxied producers and the producer name otherwise. The table is the event type with dots and dashes turned into underscores, unless `table` names a shared one.

## Destinations

`broker/destinations/<name>.yml`. A destination is a delivery endpoint and its credentials, reusable by any number of subscriptions.

```yaml
destination:
  name: crm
  description: The CRM's events API.
  type: api
  endpoint: https://crm.example.com/api/events
  auth:
    kind: api_key
    header: Api-Key
    secret_arn: crm/api-key
  rate_limit_per_second: 50
```

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | Kebab-case. Prefixes the AWS resources compiled from it |
| `description` | yes | What a delivered event does in the target system |
| `enabled` | no | `false` compiles nothing and pauses every subscription through it. The kill switch for a leaked credential |
| `type` | yes | `api` or `warehouse` today |
| `endpoint` | `api` | HTTPS URL each event is POSTed to |
| `auth` | `api` | `kind: api_key`, the `header` it goes in, and the Secrets Manager `secret_arn` |
| `rate_limit_per_second` | no | `api` only. Excess events deliver late. Defaults to 300 |

A `warehouse` destination takes no target fields. The bus module builds one rule per landing table and delivers to the Firehose streams you pass in as `landing_targets`.

## Subscriptions

`broker/subscriptions/<name>.yml`. A subscription sends some of one producer's events to one destination.

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | Kebab-case, conventionally `<destination>-<what>`. Names the rule and DLQ |
| `description` | yes | What the consumer does with the event, and what breaks if delivery stops |
| `owner` | yes | The team to ask before changing it |
| `tier` | yes | `1` when someone is waiting on the delivery, which also requires an `escalation` block (`owner`, `slack_channel`). `2` otherwise |
| `enabled` | no | `false` pauses the rule. Defaults to `true` |
| `source` | yes | A producer name. `*` is allowed only with a `warehouse` destination |
| `events` | yes | Event types from the producer's `emits`, or `*` (again `warehouse` only) |
| `destination` | yes | A destination name |
| `payload` | no | The delivered body as a flat map. A value starting `$.` is a path into the envelope; anything else is a literal. Omit it to deliver the envelope unchanged |

`payload` only substitutes values. When delivery needs logic, it belongs in a Lambda destination.
