# Pub/Sub

The `pubsub` driver gives each source a [Google Cloud Pub/Sub topic](https://docs.cloud.google.com/pubsub/docs/overview). Pub/Sub can't send an API key or map a payload, so busker also creates one Cloud Run service, which delivers for every subscription.

## Settings

| `with` | Meaning |
|---|---|
| `project` | Required. The ID of the project to create the topics in |
| `region` | Required. The region to keep events in, and to run the worker in |

busker finds credentials [the way Google's own libraries do](https://docs.cloud.google.com/docs/authentication/application-default-credentials). To use your own, run `gcloud auth application-default login`.

Turn on the services it uses first:

```bash
gcloud services enable pubsub.googleapis.com run.googleapis.com artifactregistry.googleapis.com iam.googleapis.com secretmanager.googleapis.com --project my-project
```

Sources are Google service accounts, and destinations keep their secrets in Secret Manager:

```yaml
# bus.yml
bus:
  name: prod
  driver: pubsub
  with:
    project: my-project
    region: us-central1
```

```yaml
# sources/billing.yml
source:
  name: billing
  driver: gcp-service-account
  with:
    email: billing@my-project.iam.gserviceaccount.com
  events:
  - type: invoice_paid
```

```yaml
# destinations/crm.yml
destination:
  name: crm
  driver: http
  with:
    url: https://crm.example.com/events
    auth:
      header: Api-Key
      secret: gcp-secretmanager:crm-api-key
```

A secret in another project needs its full path, such as `gcp-secretmanager:projects/other-project/secrets/crm-api-key`.

## What busker creates

| For each | Resources |
|---|---|
| Source | A topic, with a policy that lets the source's service account publish to it |
| Subscription | A dead-letter queue, which is a topic and a subscription with the same name |
| Subscription, for each source it names | A Pub/Sub subscription that pushes events to the worker |
| Secret that a destination names | Permission for the worker to read it |
| Deployment | The Cloud Run service, its service account, and an Artifact Registry repository for its image |

Names start `busker-<deployment>--`. busker doesn't create publishers' service accounts or your secrets.

- A source that's turned off keeps its topic, but its service account can't publish.
- A subscription that's turned off keeps only its dead-letter queue.
- Changing `ordered` replaces the Pub/Sub subscription. The new one takes over any events that the old one hadn't delivered, and some can arrive twice.
- busker doesn't set how far the Cloud Run service scales. If you set a minimum or maximum, an `apply` leaves it alone.

## The worker

The service runs `busker worker`, which is busker itself. An `apply` builds its container image and uploads it, so you don't need Docker. It does need a build of busker for Linux, which it finds [the same way as for Kinesis](kinesis.md#the-worker).

Only Pub/Sub can call the service. It accepts requests from inside Google Cloud, and they have to be signed by its own service account.

The worker treats any `2xx` answer as delivered. Anything else is a failed attempt, including a redirect or no answer within 10 seconds. It waits 1 second after the first failure, then 2, 4, 8 and 16, and 20 seconds between attempts after that.

A subscription that's failing doesn't hold up the others. An ordered one delivers each subject's events one at a time, and a subject that's being retried doesn't hold up other subjects.

Google can take a few minutes to act on a new permission. When a destination names a new secret, the new version of the worker waits up to 3 minutes until it can read it, and the `apply` waits too.

Its logs are in Cloud Logging, under the Cloud Run service `busker-<deployment>--worker`. They name each event it gave up on, and don't include event data unless a destination repeats some in its answer.

## Publishing

`busker apply` prints each topic's name, which publishers need. A service publishes as its own service account, and Google refuses to let it publish to another source's topic. `busker publish` uses your credentials, so it's only for testing.

From Go:

```go
// modules/bus/pubsub/example_test.go
publisher, err := pubsub.NewPublisher(ctx, "my-project", "us-central1", "prod")
if err != nil {
	return err
}
event, err := busker.NewEvent("billing", "invoice_paid", "inv-1", map[string]any{"amount": 42.5})
if err != nil {
	return err
}
return publisher.Publish(ctx, event)
```

The arguments are the bus's project, region and name. The Go publisher keeps events with the same subject in order. If one can't be sent, it doesn't send the ones behind it.

From any other language, use Google's own library. In Python:

```python
import json, uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

publisher = pubsub_v1.PublisherClient(
    publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True),
    client_options={"api_endpoint": "us-central1-pubsub.googleapis.com:443"},
)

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
    publisher.publish(topic, json.dumps(event).encode(), ordering_key=subject).result()
```

- `source` must be the source the topic belongs to, or the event isn't delivered.
- `ordering_key` keeps a subject's events in order. It can be 1,024 bytes. Use a SHA-256 hash of a longer one.
- Pub/Sub only keeps order between events published in one region, so each publisher needs the bus's region in `api_endpoint`.
- After an error, Google's library refuses that subject's later events until you call [`resume_publish`](https://docs.cloud.google.com/pubsub/docs/publisher#retry_ordering).

A source's service account can belong to another project. The topic's policy is all it needs.

## Dead letters

A dead-letter queue holds the whole event, and says why it couldn't be delivered:

```json
{
  "subscription": "crm-invoice-paid",
  "reason": "the destination answered 500 Internal Server Error: ",
  "attempts": 5,
  "time": "2026-12-24T01:30:00Z",
  "topic": "busker-prod--billing",
  "message_id": "13371337",
  "publish_time": "2026-12-24T01:29:20Z",
  "event": {"specversion": "1.0", "id": "8f14e45f", "source": "billing"}
}
```

Read a queue without removing anything from it:

```bash
gcloud pubsub subscriptions pull busker-prod--crm-invoice-paid--dead --limit 10 --project my-project
```

busker doesn't send dead-lettered events again. Queues keep records for 14 days.

Pub/Sub can't say for certain that a queue is empty, so removing a subscription from your YAML needs `--allow-data-loss` even if nothing has failed.

## Permissions

`busker apply`, `plan` and `destroy` need these roles:

| Role | On | For |
|---|---|---|
| Pub/Sub Admin (`roles/pubsub.admin`) | The project | Topics, subscriptions and dead-letter queues |
| Cloud Run Admin (`roles/run.admin`) | The project | The worker |
| Artifact Registry Administrator (`roles/artifactregistry.admin`) | The project | The worker's image |
| Service Account Admin (`roles/iam.serviceAccountAdmin`) | The project | The worker's service account |
| Service Account User (`roles/iam.serviceAccountUser`) | The project | Running the worker as that account |
| Secret Manager Admin (`roles/secretmanager.admin`) | Each secret a destination names | Letting the worker read it |
| Service Usage Consumer (`roles/serviceusage.serviceUsageConsumer`) | The project | Using your own credentials. A service account doesn't need it |

- `busker publish` needs nothing more.
- One service account delivers for the whole deployment, so it can read each secret that any destination names.
- In a project made on or before 8 April 2021, Pub/Sub's service agent also [needs to be allowed to create tokens](https://docs.cloud.google.com/pubsub/docs/authenticate-push-subscriptions).

## Limits

`busker check` enforces these where it can.

- `retention` can be up to 31 days.
- `attempts` can be up to 20, so that they fit in the 10 minutes that Pub/Sub waits for an answer.
- `max_per_second` isn't supported.
- Destinations can't be SQS queues, because the worker has no AWS credentials.
- Labels can only have lowercase letters, digits, `_` and `-`, and can be 63 characters.
- An event can be 7 MB. Pub/Sub's limit is 10 MB once the event is encoded.
- Google limits [how many topics and subscriptions](https://docs.cloud.google.com/pubsub/quotas) a project can have.
- If the worker stops partway through an event, Pub/Sub sends it again, so it can arrive twice.
