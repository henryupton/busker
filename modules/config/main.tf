# Parse the busker grammar (<broker-dir>/{producers,destinations,subscriptions}).
# One item per file, validated by `busker check`, so this parser trusts the shape
# and only re-keys by name.
locals {
  parsed_producers = {
    for file_path in fileset(var.source_directory, "producers/*.yml") :
    file_path => yamldecode(file("${var.source_directory}/${file_path}")).producer
  }

  parsed_destinations = {
    for file_path in fileset(var.source_directory, "destinations/*.yml") :
    file_path => yamldecode(file("${var.source_directory}/${file_path}")).destination
  }

  parsed_subscriptions = {
    for file_path in fileset(var.source_directory, "subscriptions/*.yml") :
    file_path => yamldecode(file("${var.source_directory}/${file_path}")).subscription
  }

  # Disabled components (enabled: false) are dropped here, so consumers only ever see
  # live config. A subscription is live only while it, its destination and its producer
  # all are: disabling a destination or producer pauses everything through it.
  producers = {
    for file_path, producer in local.parsed_producers :
    producer.name => producer
    if try(producer.enabled, true)
  }

  destinations = {
    for file_path, destination in local.parsed_destinations :
    destination.name => destination
    if try(destination.enabled, true)
  }

  subscriptions = {
    for file_path, subscription in local.parsed_subscriptions :
    subscription.name => subscription
    if try(subscription.enabled, true)
    && contains(keys(local.destinations), subscription.destination)
    && (subscription.source == "*" || contains(keys(local.producers), subscription.source))
  }

  # Republish config for proxied producers, keyed by the webhook receiver's kebab
  # source key (the webhook_source). events = the
  # publish allowlist.
  proxy_publish = {
    for name, producer in local.producers :
    replace(try(producer.publish.webhook_source, name), "_", "-") => {
      bus    = var.bus_name
      source = name
      events = [for emit in producer.emits : emit.event if emit.lane == "bus"]
    }
    if producer.publish.via == "webhook_receiver"
  }

  warehouse_subscribed = anytrue([
    for name, subscription in local.subscriptions :
    try(local.destinations[subscription.destination].type, "") == "warehouse"
  ])

  # The core of the warehouse destination: each bus-lane event lands in the producer's
  # landing source (webhook_source for proxied producers, else the producer name),
  # in its own per-event-type table by default or the shared table named via `table:`.
  bus_emits = flatten([
    for name, producer in local.producers : [
      for emit in producer.emits : {
        source     = name
        landing    = try(producer.publish.webhook_source, name)
        event_type = emit.event
        table      = try(emit.table, replace(replace(emit.event, ".", "_"), "-", "_"))
      }
      if emit.lane == "bus"
    ]
  ])

  # Bus emits grouped by landing table, keyed "<landing source>.<table>". A shared
  # table collects every event type routed to it, so it compiles to one rule matching
  # them all. Empty until a warehouse-type subscription declares the landing leg.
  landing_table_emits = {
    for emit in local.bus_emits :
    "${emit.landing}.${emit.table}" => emit...
  }

  landing_tables = local.warehouse_subscribed ? {
    for key, emits in local.landing_table_emits :
    key => {
      sources     = sort(distinct([for emit in emits : emit.source]))
      event_types = sort([for emit in emits : emit.event_type])
    }
  } : {}

  # Subscription payload reshapes as EventBridge input transformers: a `$.` value becomes
  # an input path rebased onto the event detail, anything else a literal. Placeholders are
  # the key stripped to [0-9A-Za-z], as EventBridge requires.
  subscription_transformers = {
    for name, subscription in local.subscriptions :
    name => {
      input_paths = {
        for key, value in subscription.payload :
        replace(key, "/[^0-9A-Za-z]/", "") => "$.detail.${trimprefix(value, "$.")}"
        if startswith(value, "$.")
      }
      input_template = "{${join(",", [
        for key, value in subscription.payload :
        startswith(value, "$.")
        ? "${jsonencode(key)}:<${replace(key, "/[^0-9A-Za-z]/", "")}>"
        : "${jsonencode(key)}:${jsonencode(value)}"
      ])}}"
    }
    if try(length(subscription.payload), 0) > 0
  }
}
