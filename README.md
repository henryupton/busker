# busker

busker is a language for brokering events. You declare who publishes events, where they can be delivered and which go where, in small YAML files. busker creates the infrastructure to do it.

```yaml
# subscriptions/crm-payment-failed.yml
subscription:
  name: crm-payment-failed
  description: Starts the CRM's failed payment emails.
  source: stripe
  events: [invoice.payment_failed]
  destination: crm
  payload:
    email: $.data.customer_email
    event_name: payment_failed
```

Writing that file needs no cloud knowledge. The `crm` destination already holds the address and says where its secret is kept, and `stripe` says who may publish.

The YAML doesn't depend on the bus. A module turns it into working infrastructure, and you can write your own.

| Bus | Status |
|---|---|
| [Amazon EventBridge](docs/eventbridge.md) (the 2026 Custom Event Bus) | Works |
| [Amazon Kinesis Data Streams](docs/kinesis.md) | Works |
| [Google Cloud Pub/Sub](docs/pubsub.md) | Works |
| [Amazon MSK](docs/msk.md) (Kafka) | Works |

## Install

Download a build for macOS or Linux from [the releases page](https://github.com/henryupton/busker/releases), or use Go 1.26 or later:

```bash
go install github.com/henryupton/busker/cmd/busker@v0.5.0
```

## A first broker

This creates a bus, publishes an event and reads it from a queue. You need the AWS CLI, and credentials that can create a role and a queue as well as [what busker needs](docs/eventbridge.md#permissions).

Create a queue to deliver to, and a role to publish as:

```bash
aws sqs create-queue --queue-name hello-inbox
```

```bash
aws iam create-role --role-name hello-billing --assume-role-policy-document '{"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}'
```

Make a directory called `hello` with these files, using your own account ID and Region:

```yaml
# bus.yml
bus:
  name: hello
  driver: eventbridge
  with:
    region: us-east-1
    account_id: "111111111111"
```

```yaml
# sources/billing.yml
source:
  name: billing
  driver: aws-iam
  with:
    role_arn: arn:aws:iam::111111111111:role/hello-billing
  events:
  - type: invoice_paid
```

```yaml
# destinations/inbox.yml
destination:
  name: inbox
  driver: aws-sqs
  with:
    arn: arn:aws:sqs:us-east-1:111111111111:hello-inbox
```

```yaml
# subscriptions/inbox-invoices.yml
subscription:
  name: inbox-invoices
  source: billing
  events: [invoice_paid]
  destination: inbox
  payload:
    invoice: $.subject
    amount: $.data.amount
```

Check the files, then create the bus. `apply` shows what it will change and asks first:

```bash
busker check hello
```

```bash
busker apply hello
```

Publish an event and read it back:

```bash
busker publish hello --source billing --type invoice_paid --subject inv-1 --data '{"amount": 42.5}'
```

```bash
aws sqs receive-message --wait-time-seconds 20 --queue-url "$(aws sqs get-queue-url --queue-name hello-inbox --query QueueUrl --output text)"
```

The message body is `{"invoice": "inv-1", "amount": 42.5}`.

To use Kinesis, change `driver` to `kinesis` and `name` to something else, then apply it again. Everything else stays the same. On Google Cloud, sources and secrets are Google's own, so start from [the Pub/Sub settings](docs/pubsub.md#settings).

Remove everything busker made. The flag is needed because the bus holds events:

```bash
busker destroy hello --allow-data-loss
```

busker didn't make the queue or the role, so delete those yourself:

```bash
aws sqs delete-queue --queue-url "$(aws sqs get-queue-url --queue-name hello-inbox --query QueueUrl --output text)"
```

```bash
aws iam delete-role --role-name hello-billing
```

## Commands

| Command | Does |
|---|---|
| `busker check <directory>` | Finds mistakes without calling a cloud |
| `busker plan <directory>` | Shows what `apply` would change |
| `busker apply <directory>` | Makes the cloud match the directory. `--yes` skips the question |
| `busker destroy <directory>` | Removes everything the deployment owns |
| `busker publish <directory>` | Publishes one event, for testing |
| `busker topology <directory>` | Draws the sources, destinations and subscriptions as a web page |
| `busker schema <kind>` | Prints JSON Schema for your editor |

- busker keeps no state file. It compares the YAML with what exists, and finds its own resources by name, and by tag or label.
- `apply` and `destroy` refuse to delete anything that holds events unless you pass `--allow-data-loss`.
- There's no lock. Run `apply` from one CI job at a time.

## Documentation

| Page | Covers |
|---|---|
| [The language](docs/language.md) | Every file and field, the event format, and editor support |
| [EventBridge](docs/eventbridge.md), [Kinesis](docs/kinesis.md), [Pub/Sub](docs/pubsub.md) and [MSK](docs/msk.md) | What busker creates on each, how services publish, permissions and limits |
| [Writing a module](docs/modules.md) | Adding your own source, destination or bus |
| [Design](docs/design.md) | How it works, what each bus guarantees, and what's planned |

[`examples/basic`](examples/basic) has two sources, two destinations and two subscriptions.

The module interfaces can change until `v1.0.0`.

## Licence

MIT. The topology page includes [D3](https://d3js.org), which has an [ISC licence](internal/topology/D3-LICENSE).
