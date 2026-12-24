# Kinesis

The `kinesis` driver gives each source an [Amazon Kinesis data stream](https://docs.aws.amazon.com/streams/latest/dev/introduction.html). Kinesis can't deliver events by itself, so busker also creates one AWS Lambda function, which delivers for every subscription.

## Settings

| `with` | Meaning |
|---|---|
| `region` | Required. The Region to create the streams in |
| `account_id` | Required, in quotes. busker stops if your credentials belong to another account |
| `kms_key_arn` | A KMS key of your own to encrypt the streams with. Without it, they use AWS's key for Kinesis |

busker finds credentials [the way the AWS CLI does](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html).

## What busker creates

| For each | Resources |
|---|---|
| Source | A stream, with a policy that lets the source's role publish to it |
| Subscription | A dead-letter queue |
| Subscription, for each source it names | A stream consumer, and an event source mapping that connects it to the function |
| Deployment | The function, its IAM role and its log group |

Names start `busker-<deployment>--`. busker doesn't create publishers' roles or the queues you deliver to.

- Streams are [on demand](https://docs.aws.amazon.com/streams/latest/dev/how-do-i-size-a-stream.html), so there's no capacity to set. AWS [charges for each stream](https://aws.amazon.com/kinesis/data-streams/pricing/) by the hour, even when it's idle.
- A source that's turned off keeps its stream, but its role can't publish.
- A subscription that's turned off keeps only its dead-letter queue.
- A new subscription can take a minute or two to deliver its first event. It doesn't miss any, because it starts from the time of the `apply`.

## The worker

The function runs `busker worker`, which is busker itself. An `apply` uploads it, and needs a build of busker for Linux:

| You run `apply` with | It uploads |
|---|---|
| A release, on Linux | The busker that's running |
| A release, on a Mac | The Linux build of the same release, downloaded from GitHub and checked against its checksum |
| `--worker-binary <file>` | That file |

A build of your own, such as one with [your own modules](modules.md#building-it-in), has no release to download. On a Mac, build it for Linux too:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o busker-linux .
```

```bash
busker apply hello --worker-binary busker-linux
```

The worker treats any `2xx` answer as delivered. Anything else is a failed attempt, including a redirect or no answer within 10 seconds. It waits 1 second after the first failure, then 2, 4, 8 and 16, and 20 seconds between attempts after that.

A subscription that's failing doesn't hold up the others. Inside a subscription, the worker delivers up to ten events at once from each shard, and an ordered one takes each subject's events one at a time.

Its logs are in the log group `/aws/lambda/busker-<deployment>--worker` and are kept for 14 days. They name each event it gave up on, and don't include event data unless a destination repeats some in its answer.

## Publishing

`busker apply` prints each stream's ARN, which publishers need. A service publishes with its own role's credentials, and AWS refuses to let it write to another source's stream. `busker publish` uses your credentials, so it's only for testing.

From Go:

```go
// modules/bus/kinesis/example_test.go
cfg, err := config.LoadDefaultConfig(ctx)
if err != nil {
	return err
}
event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
if err != nil {
	return err
}
return kinesis.NewPublisher(cfg, "111111111111", "prod").Publish(ctx, event)
```

The last two arguments are the bus's account and name. The Go publisher retries throttled events and keeps events with the same subject in order. If one can't be sent, it doesn't send the ones behind it.

From any other language, call `PutRecord`. In Python:

```python
import json, uuid
from datetime import datetime, timezone

import boto3

kinesis = boto3.client("kinesis")

def publish(stream_arn, source, event_type, subject, data):
    event = {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": source,
        "type": event_type,
        "subject": subject,
        "time": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }
    kinesis.put_record(
        StreamARN=stream_arn,
        PartitionKey=f"{source}/{subject}",
        Data=json.dumps(event),
    )
```

- `source` must be the source the stream belongs to, or the event isn't delivered.
- `PartitionKey` keeps a subject's events in order, so use this format for each publisher. It can be 256 characters. Use a SHA-256 hash of a longer one.
- To keep a subject in order, send its next event after the last one is accepted.
- `PutRecords` sends many events in one request. AWS can accept some and refuse others, so check `FailedRecordCount`.

### From another AWS account

Give the source a `role_arn` in the other account, and set `kms_key_arn`, because AWS's own key can't be used from another account. busker lets that role publish by adding it to the stream's policy. The other account must allow it too, so `busker apply` prints the policy to attach to the role there. The key's own policy must let that account use `kms:GenerateDataKey`.

## Dead letters

A dead-letter queue holds the whole event, and says why it couldn't be delivered:

```json
{
  "subscription": "crm-invoice-paid",
  "reason": "the destination answered 500 Internal Server Error: ",
  "attempts": 5,
  "time": "2026-12-24T01:30:00Z",
  "stream": "busker-prod--billing",
  "sequence_number": "49668...",
  "event": {"specversion": "1.0", "id": "8f14e45f", "source": "billing"}
}
```

busker doesn't send dead-lettered events again. An event of almost 1 MB doesn't fit in the queue with its reason, so `event` is left out and `sequence_number` finds it in the stream.

Queues keep records for 14 days. busker won't delete one that has records in it unless you pass `--allow-data-loss`.

## Permissions

`busker apply`, `plan` and `destroy` need these permissions. Put your own ARNs in the last statement: the secrets your destinations name.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindResources",
      "Effect": "Allow",
      "Action": ["kinesis:ListStreams", "sqs:ListQueues", "logs:DescribeLogGroups", "iam:ListRoles"],
      "Resource": "*"
    },
    {
      "Sid": "Streams",
      "Effect": "Allow",
      "Action": [
        "kinesis:CreateStream", "kinesis:DeleteStream", "kinesis:DescribeStreamSummary", "kinesis:UpdateStreamMode",
        "kinesis:StartStreamEncryption", "kinesis:IncreaseStreamRetentionPeriod", "kinesis:DecreaseStreamRetentionPeriod",
        "kinesis:GetResourcePolicy", "kinesis:PutResourcePolicy", "kinesis:DeleteResourcePolicy",
        "kinesis:ListStreamConsumers", "kinesis:RegisterStreamConsumer", "kinesis:DescribeStreamConsumer", "kinesis:DeregisterStreamConsumer",
        "kinesis:AddTagsToStream", "kinesis:ListTagsForResource", "kinesis:TagResource", "kinesis:UntagResource"
      ],
      "Resource": "arn:aws:kinesis:*:*:stream/busker-*"
    },
    {
      "Sid": "DeadLetterQueues",
      "Effect": "Allow",
      "Action": [
        "sqs:CreateQueue", "sqs:DeleteQueue", "sqs:GetQueueUrl", "sqs:GetQueueAttributes", "sqs:SetQueueAttributes",
        "sqs:ListQueueTags", "sqs:TagQueue", "sqs:UntagQueue"
      ],
      "Resource": "arn:aws:sqs:*:*:busker-*"
    },
    {
      "Sid": "Worker",
      "Effect": "Allow",
      "Action": [
        "lambda:CreateFunction", "lambda:DeleteFunction", "lambda:GetFunction", "lambda:GetFunctionConfiguration",
        "lambda:UpdateFunctionCode", "lambda:UpdateFunctionConfiguration", "lambda:TagResource", "lambda:UntagResource"
      ],
      "Resource": "arn:aws:lambda:*:*:function:busker-*"
    },
    {
      "Sid": "EventSourceMappings",
      "Effect": "Allow",
      "Action": [
        "lambda:ListEventSourceMappings", "lambda:CreateEventSourceMapping", "lambda:UpdateEventSourceMapping",
        "lambda:DeleteEventSourceMapping", "lambda:TagResource"
      ],
      "Resource": "*"
    },
    {
      "Sid": "WorkerLogs",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup", "logs:DeleteLogGroup", "logs:PutRetentionPolicy",
        "logs:ListTagsForResource", "logs:TagResource", "logs:UntagResource"
      ],
      "Resource": "arn:aws:logs:*:*:log-group:/aws/lambda/busker-*"
    },
    {
      "Sid": "WorkerRole",
      "Effect": "Allow",
      "Action": [
        "iam:CreateRole", "iam:DeleteRole", "iam:GetRole", "iam:TagRole", "iam:PassRole", "iam:UpdateAssumeRolePolicy",
        "iam:ListRolePolicies", "iam:GetRolePolicy", "iam:PutRolePolicy", "iam:DeleteRolePolicy"
      ],
      "Resource": "arn:aws:iam::*:role/busker/*"
    },
    {
      "Sid": "DestinationSecrets",
      "Effect": "Allow",
      "Action": "secretsmanager:DescribeSecret",
      "Resource": "arn:aws:secretsmanager:ap-southeast-2:111111111111:secret:crm/api-key-*"
    }
  ]
}
```

- `busker publish` also needs `kinesis:PutRecords` on the streams.
- A KMS key of your own needs `kms:GenerateDataKey` for publishers, and `kms:Decrypt` for the worker's role. busker adds the second to the role.
- If a secret or a queue you deliver to uses a KMS key of your own, its key policy must let the worker's role use it.
- One role delivers for the whole deployment, so it can read each secret that any destination names.

## Limits

`busker check` enforces these where it can.

- A source can have 20 subscriptions.
- `retention` can be up to 365 days.
- `attempts` can be up to 20, so that they fit in one run of the function.
- `max_per_second` isn't supported.
- An ordered subscription that delivers to SQS needs a FIFO queue, and a FIFO queue needs an ordered subscription.
- An event can be 1 MB.
- A subscription's event types can take up 4,096 bytes once converted to a filter.
- AWS limits [how many on-demand streams](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html) an account can have in a Region.
- If the function stops partway through a batch, the events it hadn't finished are sent again, so some can arrive twice.
