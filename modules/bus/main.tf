# The bus plus everything the grammar compiles to: publish rights scoped by events:source, API destinations, subscription
# rules with transformers and DLQs. The landing leg's per-table Firehose streams are
# yours and arrive as landing_targets.

locals {
  iam_producers     = { for name, producer in var.producers : name => producer if producer.publish.via == "iam" }
  proxied_producers = { for name, producer in var.producers : name => producer if producer.publish.via == "webhook_receiver" }

  api_destinations = { for name, destination in var.destinations : name => destination if destination.type == "api" }

  api_subscriptions = {
    for name, subscription in var.subscriptions :
    name => subscription
    if contains(keys(local.api_destinations), subscription.destination)
  }

  # Subscriptions to a destination type the module cannot compile yet. The enum is the
  # extensibility axis: implement the type here, then it is available everywhere.
  supported_destination_types = ["api", "warehouse"]
  unsupported_subscriptions = [
    for name, subscription in var.subscriptions :
    name
    if !contains(local.supported_destination_types, try(var.destinations[subscription.destination].type, ""))
  ]

}

resource "aws_cloudwatch_event_bus" "this" {
  name = var.name

  lifecycle {
    precondition {
      condition     = length(local.unsupported_subscriptions) == 0
      error_message = "Subscriptions target destination types the busker bus module does not compile yet: ${join(", ", local.unsupported_subscriptions)}. Supported: ${join(", ", local.supported_destination_types)}."
    }
    precondition {
      condition     = alltrue([for name, s in local.api_subscriptions : s.source != "*" && s.events != "*"])
      error_message = "Only the warehouse catch-all subscription may use wildcards; api subscriptions must name their source and events."
    }
    precondition {
      condition     = alltrue([for name, p in var.producers : contains(["iam", "webhook_receiver"], p.publish.via)])
      error_message = "Enabled producers use a publish.via the busker bus module does not compile yet: ${join(", ", [for name, p in var.producers : name if !contains(["iam", "webhook_receiver"], p.publish.via)])}. Compiled: iam, webhook_receiver."
    }
  }
}

# Replay insurance: a mis-routed period can be re-driven through any rule. Retention
# stays short on purpose: archives are immutable and cannot honour right-to-erasure, so
# long history belongs in the landing tables and PII ages out here by expiry.
resource "aws_cloudwatch_event_archive" "this" {
  name             = var.name
  event_source_arn = aws_cloudwatch_event_bus.this.arn
  retention_days   = 30
}

# --- Producers: publish rights scoped by events:source -------------------------------

# Cross-account iam producers publish directly; each may only stamp its own source.
data "aws_iam_policy_document" "bus_policy" {
  count = length(local.iam_producers) > 0 ? 1 : 0

  dynamic "statement" {
    for_each = local.iam_producers
    content {
      sid     = "Publish${replace(title(replace(statement.key, "_", " ")), " ", "")}"
      effect  = "Allow"
      actions = ["events:PutEvents"]

      principals {
        type        = "AWS"
        identifiers = [statement.value.publish.role_arn]
      }

      resources = [aws_cloudwatch_event_bus.this.arn]

      condition {
        test     = "StringEquals"
        variable = "events:source"
        values   = [statement.key]
      }
    }
  }
}

resource "aws_cloudwatch_event_bus_policy" "this" {
  count = length(local.iam_producers) > 0 ? 1 : 0

  event_bus_name = aws_cloudwatch_event_bus.this.name
  policy         = data.aws_iam_policy_document.bus_policy[0].json
}

# Vendor producers are proxied by a webhook receiver you run, which holds their publish rights
# and stamps their source. Scoped to the proxied producer names, so a receiver bug cannot
# spoof an iam producer's namespace.
data "aws_iam_policy_document" "proxy_publish" {
  count = length(local.proxied_producers) > 0 ? 1 : 0

  statement {
    sid       = "PublishProxiedProducers"
    effect    = "Allow"
    actions   = ["events:PutEvents"]
    resources = [aws_cloudwatch_event_bus.this.arn]

    condition {
      test     = "StringEquals"
      variable = "events:source"
      values   = sort(keys(local.proxied_producers))
    }
  }
}

resource "aws_iam_role_policy" "proxy_publish" {
  for_each = length(local.proxied_producers) > 0 ? toset(var.proxy_publisher_role_names) : toset([])

  name   = "${var.name}-publish"
  role   = each.value
  policy = data.aws_iam_policy_document.proxy_publish[0].json
}

# --- Landing leg: one rule per landing table -----------------------------------------

data "aws_iam_policy_document" "eventbridge_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    # Confused-deputy guard: without it the service principal is unqualified, so the
    # trust says "any EventBridge, anywhere" rather than "EventBridge acting for us".
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.aws_account_id]
    }
  }
}

data "aws_iam_policy_document" "landing_firehose" {
  count = length(var.landing_targets) > 0 ? 1 : 0

  statement {
    sid       = "PutToLandingStreams"
    effect    = "Allow"
    actions   = ["firehose:PutRecord", "firehose:PutRecordBatch"]
    resources = sort([for key, target in var.landing_targets : target.stream_arn])
  }
}

resource "aws_iam_role" "landing" {
  count = length(var.landing_targets) > 0 ? 1 : 0

  name               = "${var.name}-landing"
  description        = "EventBridge target role delivering broker envelopes to the per-table landing Firehose streams"
  assume_role_policy = data.aws_iam_policy_document.eventbridge_assume_role.json
}

resource "aws_iam_role_policy" "landing" {
  count = length(var.landing_targets) > 0 ? 1 : 0

  name   = "put-landing-streams"
  role   = aws_iam_role.landing[0].name
  policy = data.aws_iam_policy_document.landing_firehose[0].json
}

resource "aws_sqs_queue" "landing_dlq" {
  count = length(var.landing_targets) > 0 ? 1 : 0

  name                      = "${var.name}-landing-dlq"
  message_retention_seconds = 1209600
}

resource "aws_cloudwatch_event_rule" "landing" {
  for_each = var.landing_targets

  # Bounded to EventBridge's 64-char rule-name limit: readable prefix + short hash.
  # One rule per landing table: one event type for a flat per-event-type table,
  # several for a shared multi-event-type table.
  name           = "ebl-${substr(replace(each.key, ".", "-"), 0, 47)}-${substr(sha1(each.key), 0, 8)}"
  description    = "Land ${join(", ", each.value.sources)} envelopes (${join(", ", each.value.event_types)}) in ${each.key}"
  event_bus_name = aws_cloudwatch_event_bus.this.name
  event_pattern = jsonencode({
    source        = each.value.sources
    "detail-type" = each.value.event_types
  })
}

resource "aws_cloudwatch_event_target" "landing" {
  for_each = var.landing_targets

  rule           = aws_cloudwatch_event_rule.landing[each.key].name
  event_bus_name = aws_cloudwatch_event_bus.this.name
  target_id      = "firehose"
  arn            = each.value.stream_arn
  role_arn       = aws_iam_role.landing[0].arn

  # The full EventBridge event goes to the stream, so the landing transform can
  # unwrap detail and keep the wrapper's provenance (id, time, replay-name).
  dead_letter_config {
    arn = aws_sqs_queue.landing_dlq[0].arn
  }
}

# --- API destinations: connections + endpoints ----------------------------------------

data "aws_secretsmanager_secret_version" "api_destination" {
  for_each = local.api_destinations

  secret_id = each.value.auth.secret_arn
}

resource "aws_cloudwatch_event_connection" "this" {
  for_each = local.api_destinations

  name               = "${var.name}-${each.key}"
  description        = each.value.description
  authorization_type = "API_KEY"

  auth_parameters {
    api_key {
      key   = each.value.auth.header
      value = data.aws_secretsmanager_secret_version.api_destination[each.key].secret_string
    }
  }

  lifecycle {
    precondition {
      condition     = each.value.auth.kind == "api_key"
      error_message = "Destination '${each.key}' uses auth kind '${each.value.auth.kind}'; only api_key is compiled yet."
    }
  }
}

resource "aws_cloudwatch_event_api_destination" "this" {
  for_each = local.api_destinations

  name                             = "${var.name}-${each.key}"
  description                      = each.value.description
  connection_arn                   = aws_cloudwatch_event_connection.this[each.key].arn
  invocation_endpoint              = each.value.endpoint
  http_method                      = "POST"
  invocation_rate_limit_per_second = try(each.value.rate_limit_per_second, 300)
}

# --- Subscriptions: rules, transformers, DLQs ------------------------------------------

data "aws_iam_policy_document" "invoke_api_destinations" {
  count = length(local.api_subscriptions) > 0 ? 1 : 0

  statement {
    sid       = "InvokeApiDestinations"
    effect    = "Allow"
    actions   = ["events:InvokeApiDestination"]
    resources = sort([for name, destination in aws_cloudwatch_event_api_destination.this : destination.arn])
  }
}

resource "aws_iam_role" "invoke_api" {
  count = length(local.api_subscriptions) > 0 ? 1 : 0

  name               = "${var.name}-invoke-api"
  description        = "EventBridge target role invoking the broker's API destinations"
  assume_role_policy = data.aws_iam_policy_document.eventbridge_assume_role.json
}

resource "aws_iam_role_policy" "invoke_api" {
  count = length(local.api_subscriptions) > 0 ? 1 : 0

  name   = "invoke-api-destinations"
  role   = aws_iam_role.invoke_api[0].name
  policy = data.aws_iam_policy_document.invoke_api_destinations[0].json
}

resource "aws_sqs_queue" "subscription_dlq" {
  for_each = local.api_subscriptions

  name                      = "${var.name}-${each.key}-dlq"
  message_retention_seconds = 1209600
}

resource "aws_cloudwatch_event_rule" "subscription" {
  for_each = local.api_subscriptions

  name           = "ebs-${substr(each.key, 0, 47)}-${substr(sha1(each.key), 0, 8)}"
  description    = each.value.description
  event_bus_name = aws_cloudwatch_event_bus.this.name
  event_pattern = jsonencode({
    source        = [each.value.source]
    "detail-type" = each.value.events
  })
}

resource "aws_cloudwatch_event_target" "subscription" {
  for_each = local.api_subscriptions

  rule           = aws_cloudwatch_event_rule.subscription[each.key].name
  event_bus_name = aws_cloudwatch_event_bus.this.name
  target_id      = "api-destination"
  arn            = aws_cloudwatch_event_api_destination.this[each.value.destination].arn
  role_arn       = aws_iam_role.invoke_api[0].arn

  # Payload reshapes arrive compiled by the config module; this module never
  # parses the reshape grammar.
  dynamic "input_transformer" {
    for_each = contains(keys(var.subscription_transformers), each.key) ? [var.subscription_transformers[each.key]] : []
    content {
      input_paths    = input_transformer.value.input_paths
      input_template = input_transformer.value.input_template
    }
  }

  retry_policy {
    maximum_retry_attempts       = 8
    maximum_event_age_in_seconds = 3600
  }

  dead_letter_config {
    arn = aws_sqs_queue.subscription_dlq[each.key].arn
  }
}

# --- DLQ policies: only this bus's rules may dead-letter into the queues ---------------

data "aws_iam_policy_document" "landing_dlq" {
  count = length(var.landing_targets) > 0 ? 1 : 0

  statement {
    sid     = "AllowEventBridgeDeadLetter"
    effect  = "Allow"
    actions = ["sqs:SendMessage"]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    resources = [aws_sqs_queue.landing_dlq[0].arn]

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = sort([for key, rule in aws_cloudwatch_event_rule.landing : rule.arn])
    }
  }
}

resource "aws_sqs_queue_policy" "landing_dlq" {
  count = length(var.landing_targets) > 0 ? 1 : 0

  queue_url = aws_sqs_queue.landing_dlq[0].id
  policy    = data.aws_iam_policy_document.landing_dlq[0].json
}

data "aws_iam_policy_document" "subscription_dlq" {
  for_each = local.api_subscriptions

  statement {
    sid     = "AllowEventBridgeDeadLetter"
    effect  = "Allow"
    actions = ["sqs:SendMessage"]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    resources = [aws_sqs_queue.subscription_dlq[each.key].arn]

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_event_rule.subscription[each.key].arn]
    }
  }
}

resource "aws_sqs_queue_policy" "subscription_dlq" {
  for_each = local.api_subscriptions

  queue_url = aws_sqs_queue.subscription_dlq[each.key].id
  policy    = data.aws_iam_policy_document.subscription_dlq[each.key].json
}
