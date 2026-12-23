# EventBridge

The `eventbridge` driver uses the [Custom Event Bus](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-custom-bus-what-is.html) that AWS released in September 2026. AWS now calls the older rules-and-targets bus "Classic", and busker doesn't support it. The new bus isn't in [every Region](https://docs.aws.amazon.com/eventbridge/latest/userguide/feature-availability.html).

## Settings

| `with` | Meaning |
|---|---|
| `region` | Required. The Region to create the bus in |
| `account_id` | Required, in quotes. busker stops if your credentials belong to another account |

busker finds credentials [the way the AWS CLI does](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html).

## What busker creates

| For each | Resources |
|---|---|
| Deployment | An event bus |
| Role that publishes | An IAM policy, attached to the role, that lets it publish as its own sources |
| `http` destination | A connection holding the secret, and an API destination |
| Subscription | A dead-letter queue, and an IAM role to deliver with |
| Subscription, for each source it names | A subscriber |

Names start `busker-<deployment>--`. busker doesn't create publishers' roles or the queues you deliver to.

## Publishing

`busker apply` prints the bus's ARN, which publishers need. A service publishes with its own role's credentials, and AWS refuses events that name a source the role isn't declared for. `busker publish` uses your credentials, so it's only for testing.

From Go:

```go
// modules/bus/eventbridge/example_test.go
cfg, err := config.LoadDefaultConfig(ctx)
if err != nil {
	return err
}
event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
if err != nil {
	return err
}
return eventbridge.NewPublisher(cfg, busARN).Publish(ctx, event)
```

The Go publisher retries throttled events and keeps events with the same subject in order. If one can't be sent, it doesn't send the ones behind it.

From any other language, call `PutRawEvents` in the `eventbridgev2` API. In Python:

```python
import json, uuid
from datetime import datetime, timezone

import boto3

events = boto3.client("eventbridgev2")

def publish(bus_arn, source, event_type, subject, data):
    event = {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": source,
        "type": event_type,
        "subject": subject,
        "time": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }
    result = events.put_raw_events(
        EventBusArn=bus_arn,
        Entries=[{
            "Data": json.dumps(event),
            "Metadata": {"ce-source": source, "ce-type": event_type},
            "SystemMetadata": {
                "ContentType": "application/json",
                "EventGroupId": f"{source}/{subject}",
                "DeduplicationId": f"{source}/{event['id']}",
            },
        }],
    )
    if result["FailedEntryCount"]:
        raise RuntimeError(result["Entries"][0]["ErrorMessage"])
```

- `ce-source` and `ce-type` must match the event's `source` and `type`, or the event isn't delivered.
- `EventGroupId` keeps a subject's events in order.
- `EventGroupId` and `DeduplicationId` can be 128 characters, without spaces. Hash longer values.
- AWS can accept some entries in a request and refuse others, so check `FailedEntryCount`. To keep a subject in order, send its next event after the last one is accepted.

### From another AWS account

Give the source a `role_arn` in the other account. busker lets that role publish by adding it to the bus's resource policy. The other account must allow it too, so `busker apply` prints the policy to attach to the role there.

## Dead letters

A record in a dead-letter queue gives the event's `source` and `id` and says why delivery failed. The event stays on the bus until retention ends. busker doesn't send dead-lettered events again.

Queues keep records for 14 days. busker won't delete one that has records in it unless you pass `--allow-data-loss`.

## Permissions

`busker apply`, `plan` and `destroy` need these permissions. Put your own ARNs in the last two statements: the roles your sources name, and the secrets your destinations name.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindResources",
      "Effect": "Allow",
      "Action": ["sqs:ListQueues", "iam:ListRoles", "iam:ListPolicies"],
      "Resource": "*"
    },
    {
      "Sid": "EventBridge",
      "Effect": "Allow",
      "Action": [
        "events:ListEventBuses", "events:CreateEventBus", "events:DescribeEventBus", "events:UpdateEventBus", "events:DeleteEventBus",
        "events:GetResourcePolicy", "events:PutResourcePolicy", "events:DeleteResourcePolicy",
        "events:ListSubscribers", "events:CreateSubscriber", "events:DescribeSubscriber", "events:UpdateSubscriber", "events:DeleteSubscriber",
        "events:ListTagsForResource", "events:TagResource", "events:UntagResource",
        "events:ListConnections", "events:CreateConnection", "events:DescribeConnection", "events:UpdateConnection", "events:DeleteConnection",
        "events:ListApiDestinations", "events:CreateApiDestination", "events:DescribeApiDestination", "events:UpdateApiDestination", "events:DeleteApiDestination"
      ],
      "Resource": "*"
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
      "Sid": "RolesAndPolicies",
      "Effect": "Allow",
      "Action": [
        "iam:CreateRole", "iam:DeleteRole", "iam:GetRole", "iam:TagRole", "iam:PassRole", "iam:UpdateAssumeRolePolicy",
        "iam:GetRolePolicy", "iam:PutRolePolicy", "iam:DeleteRolePolicy",
        "iam:CreatePolicy", "iam:DeletePolicy", "iam:GetPolicy", "iam:TagPolicy", "iam:ListEntitiesForPolicy",
        "iam:CreatePolicyVersion", "iam:DeletePolicyVersion", "iam:GetPolicyVersion", "iam:ListPolicyVersions"
      ],
      "Resource": ["arn:aws:iam::*:role/busker/*", "arn:aws:iam::*:policy/busker/*"]
    },
    {
      "Sid": "ConnectionSecrets",
      "Effect": "Allow",
      "Action": [
        "secretsmanager:CreateSecret", "secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue",
        "secretsmanager:PutSecretValue", "secretsmanager:UpdateSecret", "secretsmanager:DeleteSecret"
      ],
      "Resource": "arn:aws:secretsmanager:*:*:secret:events!connection/busker-*"
    },
    {
      "Sid": "FirstConnection",
      "Effect": "Allow",
      "Action": "iam:CreateServiceLinkedRole",
      "Resource": "arn:aws:iam::*:role/aws-service-role/apidestinations.events.amazonaws.com/*"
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
      "Action": ["secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue"],
      "Resource": "arn:aws:secretsmanager:ap-southeast-2:111111111111:secret:crm/api-key-*"
    }
  ]
}
```

- EventBridge keeps each connection's secret in a secret of its own, so the policy covers `events!connection/`.
- The first connection in an account makes AWS create [a service-linked role](https://docs.aws.amazon.com/eventbridge/latest/userguide/using-service-linked-roles-service-action-1.html), which needs `iam:CreateServiceLinkedRole`.
- `busker publish` also needs `events:PutRawEvents` on the bus.

## Limits

`busker check` enforces these where it can.

- An account can have [five buses per Region](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-quota.html) until you ask AWS for more. Each deployment uses one.
- `retention` can be up to 365 days.
- An `http` destination needs `auth`, and its secret must be in AWS Secrets Manager.
- An `http` destination without `max_per_second` gets up to 300 requests a second.
- An `aws-sqs` queue must be in the bus's own account and Region. An ordered subscription needs a FIFO queue, and a FIFO queue needs an ordered subscription.
- A subscription's event types can take up 4,096 bytes once converted to a filter, and its `payload` 8,192 characters.
- While an event in an ordered subscription is being retried, EventBridge [holds that subscription's other events](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-custom-bus-ordering.html).

AWS can't change a subscriber's destination or ordering in place. busker creates the new subscriber before deleting the old one, so events published during the change aren't missed, though some can arrive twice. An event the old subscriber was still retrying isn't delivered.
