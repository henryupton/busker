# MSK

The `msk` driver gives each source a Kafka topic on an [Amazon MSK](https://docs.aws.amazon.com/msk/latest/developerguide/what-is-msk.html) cluster that you already have. Kafka can't deliver events by itself, so busker also creates one AWS Lambda function, which delivers for every subscription.

## The cluster

busker adds topics to your cluster, and doesn't change its settings. The cluster needs to:

- be [provisioned](https://docs.aws.amazon.com/msk/latest/developerguide/msk-provisioned.html), because AWS can't manage topics on MSK Serverless
- run Kafka 3.6 or later
- have [IAM access control](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html) turned on
- have unauthenticated access turned off, or anyone who can reach it could publish as any source
- have a security group that lets in port 9098 from itself, because Lambda connects using the cluster's own security groups

`busker plan` checks each of these except the last. If the cluster also accepts passwords or client certificates, use Kafka's own access rules to keep those clients out of busker's topics. IAM policies don't apply to them.

## Settings

```yaml
# bus.yml
bus:
  name: prod
  driver: msk
  with:
    region: us-east-1
    account_id: "111111111111"
    cluster_arn: arn:aws:kafka:us-east-1:111111111111:cluster/events/1a2b3c4d-5e6f-7a8b-9c0d-1e2f3a4b5c6d-7
```

| `with` | Meaning |
|---|---|
| `region` | Required. The Region the cluster is in |
| `account_id` | Required, in quotes. busker stops if your credentials belong to another account |
| `cluster_arn` | Required. The cluster to use |
| `partitions` | How many partitions each topic has, which is 6 unless you set it. You can raise it later, but Kafka can't lower it |

busker finds credentials [the way the AWS CLI does](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html). It manages topics through AWS's API, so `plan`, `apply` and `destroy` work from outside the cluster's network.

A subject's events go to one partition. Raising `partitions` moves some subjects to a different one, so events published just before and just after the change can arrive out of order.

## What busker creates

| For each | Resources |
|---|---|
| Source | A topic |
| Role that publishes | A policy on the role, that lets it publish to its own sources' topics |
| Subscription | A dead-letter queue, and an alias of the function |
| Subscription, for each source it names | An event source mapping, which reads the topic and calls the alias |
| Deployment | The function, its IAM role, its log group, and a topic for [batches that crash it](#when-the-function-crashes) |

Names start `busker-<deployment>--`. busker doesn't create the cluster, publishers' roles or the queues you deliver to.

- Each topic keeps three copies of an event, or one on each broker if there are only two.
- busker finds its topics by name, because AWS's SDK for Go can't tag one. A source's `labels` aren't copied to its topic.
- A source that's turned off keeps its topic, but its role can't publish.
- A subscription that's turned off keeps only its dead-letter queue.
- A new subscription can take a few minutes to deliver its first event. It doesn't miss any, because it starts from the time of the `apply`.
- Lambda keeps at least one [poller](https://docs.aws.amazon.com/lambda/latest/dg/kafka-scaling-modes.html) running for the deployment, and [charges for it](https://aws.amazon.com/lambda/pricing/) by the hour, even when it's idle. The subscriptions share it, and Lambda adds more when there's more to read. With pollers, the cluster's network doesn't need a NAT gateway or VPC endpoints.
- Lambda puts network interfaces in the cluster's subnets. `busker destroy` waits a few minutes for Lambda to remove them, and so does an `apply` that turns off the last subscription.

## The worker

It works [the same way as for Kinesis](kinesis.md#the-worker), including the build of busker for Linux that an `apply` needs, how it retries and where its logs are.

Lambda reads up to 100 events at a time from a topic, and the worker delivers up to ten of them at once. An ordered subscription takes each subject's events one at a time.

## Publishing

`busker apply` prints each topic's name and the brokers' addresses, which publishers need. A service publishes with its own role's credentials, and the cluster refuses to let it write to another source's topic.

A publisher has to run somewhere that can reach the brokers, which is usually only the cluster's own network. That goes for `busker publish` too. It uses your credentials, so it's only for testing.

From Go:

```go
// modules/bus/msk/example_test.go
publisher := msk.NewPublisher(cfg, brokers, "prod")
defer publisher.Close()

event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
if err != nil {
	return err
}
return publisher.Publish(ctx, event)
```

`cfg` holds AWS credentials, `brokers` is what `busker apply` printed, and `prod` is the bus's name. Make one publisher and share it, because each one opens its own connections. It keeps events with the same subject in order. If one can't be sent, it doesn't send the ones behind it.

From any other language, use a Kafka client that can [sign in with IAM](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html). In Python, with `confluent-kafka` and `aws-msk-iam-sasl-signer-python`:

```python
import json, uuid
from datetime import datetime, timezone

from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from confluent_kafka import KafkaException, Producer

def sign_in(_):
    token, expires_ms = MSKAuthTokenProvider.generate_auth_token("us-east-1")
    return token, expires_ms / 1000

producer = Producer({
    "bootstrap.servers": "b-1.events.example.com:9098,b-2.events.example.com:9098",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "OAUTHBEARER",
    "oauth_cb": sign_in,
    "enable.idempotence": True,
    "partitioner": "murmur2_random",
})

def publish(topic, source, event_type, subject, data):
    event = {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": source,
        "type": event_type,
        "subject": subject,
        "time": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }
    refused = []
    producer.produce(topic, key=subject, value=json.dumps(event), on_delivery=lambda err, _: refused.append(err) if err else None)
    producer.flush()
    if refused:
        raise KafkaException(refused[0])
```

- `source` must be the source the topic belongs to, or the event isn't delivered.
- `key` is the subject on its own, and keeps the subject's events in order.
- `murmur2_random` is how Java's Kafka client and busker choose a partition. If two publishers send events for one subject and choose differently, those events can arrive out of order.
- `flush` waits until the event is accepted. A busy service can send many events before it calls `flush`, and check each one's `on_delivery`.

## Dead letters

A dead-letter queue holds the whole event, and says why it couldn't be delivered:

```json
{
  "subscription": "crm-invoice-paid",
  "reason": "the destination answered 500 Internal Server Error: ",
  "attempts": 5,
  "time": "2026-12-24T01:30:00Z",
  "topic": "busker-prod--billing",
  "partition": 3,
  "offset": 1042,
  "event": {"specversion": "1.0", "id": "8f14e45f", "source": "billing"}
}
```

busker doesn't send dead-lettered events again. An event of almost 1 MB doesn't fit in the queue with its reason, so `event` is left out, and `partition` and `offset` find it in the topic.

Queues keep records for 14 days. busker won't delete one that has records in it unless you pass `--allow-data-loss`.

### When the function crashes

The queues are for events that a destination didn't accept. If the function crashes, or can't write to a dead-letter queue, Lambda sends it the same batch again. It tries 100 more times, up to a minute apart, which takes about an hour and a half. Newer events in the same partition wait for that subscription until it's done. Each try starts from the first event that wasn't finished, so some events can arrive many times.

After that, Lambda puts the batch in the topic `busker-<deployment>--worker--dead` and carries on. Each record holds the whole batch in [Lambda's own format](https://docs.aws.amazon.com/lambda/latest/dg/kafka-on-failure-destination.html#kafka-ofd-record-format), with the events in base64. The topic keeps records for 14 days, and busker doesn't send them again.

## Permissions

`busker apply`, `plan` and `destroy` need these permissions. Put your own ARNs in the statements about the cluster and its topics, and in the last two: the roles your sources name, and the secrets your destinations name.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindResources",
      "Effect": "Allow",
      "Action": ["kafka:GetBootstrapBrokers", "sqs:ListQueues", "logs:DescribeLogGroups", "iam:ListRoles", "iam:ListPolicies"],
      "Resource": "*"
    },
    {
      "Sid": "Cluster",
      "Effect": "Allow",
      "Action": ["kafka:DescribeClusterV2", "kafka:ListTopics", "kafka-cluster:Connect"],
      "Resource": "arn:aws:kafka:us-east-1:111111111111:cluster/events/1a2b3c4d-5e6f-7a8b-9c0d-1e2f3a4b5c6d-7"
    },
    {
      "Sid": "FindTopics",
      "Effect": "Allow",
      "Action": "kafka-cluster:DescribeTopic",
      "Resource": "arn:aws:kafka:us-east-1:111111111111:topic/events/1a2b3c4d-5e6f-7a8b-9c0d-1e2f3a4b5c6d-7/*"
    },
    {
      "Sid": "Topics",
      "Effect": "Allow",
      "Action": [
        "kafka:CreateTopic", "kafka:DescribeTopic", "kafka:UpdateTopic", "kafka:DeleteTopic",
        "kafka-cluster:CreateTopic", "kafka-cluster:AlterTopic", "kafka-cluster:DeleteTopic",
        "kafka-cluster:DescribeTopicDynamicConfiguration", "kafka-cluster:AlterTopicDynamicConfiguration"
      ],
      "Resource": "arn:aws:kafka:us-east-1:111111111111:topic/events/1a2b3c4d-5e6f-7a8b-9c0d-1e2f3a4b5c6d-7/busker-*"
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
        "lambda:UpdateFunctionCode", "lambda:UpdateFunctionConfiguration", "lambda:TagResource", "lambda:UntagResource",
        "lambda:ListAliases", "lambda:CreateAlias", "lambda:UpdateAlias", "lambda:DeleteAlias"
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
      "Sid": "PublishPolicies",
      "Effect": "Allow",
      "Action": [
        "iam:CreatePolicy", "iam:DeletePolicy", "iam:GetPolicy", "iam:TagPolicy", "iam:ListEntitiesForPolicy",
        "iam:CreatePolicyVersion", "iam:DeletePolicyVersion", "iam:GetPolicyVersion", "iam:ListPolicyVersions"
      ],
      "Resource": "arn:aws:iam::*:policy/busker/*"
    },
    {
      "Sid": "PublishersRoles",
      "Effect": "Allow",
      "Action": ["iam:GetRole", "iam:AttachRolePolicy", "iam:DetachRolePolicy"],
      "Resource": "arn:aws:iam::111111111111:role/billing"
    },
    {
      "Sid": "DestinationSecrets",
      "Effect": "Allow",
      "Action": "secretsmanager:DescribeSecret",
      "Resource": "arn:aws:secretsmanager:us-east-1:111111111111:secret:crm/api-key-*"
    }
  ]
}
```

- `busker publish` also needs `kafka-cluster:WriteDataIdempotently` on the cluster, and `kafka-cluster:WriteData` on the topics.
- If a secret or a queue you deliver to uses a KMS key of your own, its key policy must let the worker's role use it.
- One role delivers for the whole deployment, so it can read each secret that any destination names.

## Limits

`busker check` enforces these where it can.

- A publisher's role has to be in the cluster's AWS account.
- A deployment can have 100 event source mappings. Each source that a subscription names counts as one.
- A role can publish for as many sources as fit in an IAM policy of 6,144 characters.
- `attempts` can be up to 20, so that they fit in one run of the function.
- `max_per_second` isn't supported.
- An ordered subscription that delivers to SQS needs a FIFO queue, and a FIFO queue needs an ordered subscription.
- An event can be 1 MB, or less if the cluster's own limit is lower.
- A subscription's event types can take up 4,096 bytes once converted to a filter.
- AWS recommends [a limit on partitions](https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices.html) for each size of broker. A topic uses `partitions` times its number of copies.
- If the function stops partway through a batch, the events it hadn't finished are sent again, so some can arrive twice.
