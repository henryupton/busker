output "producers" {
  description = "Broker producers keyed by name: who may publish, and their event catalogue"
  value       = local.producers
}

output "destinations" {
  description = "Broker destinations keyed by name: reusable delivery endpoints"
  value       = local.destinations
}

output "subscriptions" {
  description = "Broker subscriptions keyed by name: routing from producer events to a destination"
  value       = local.subscriptions
}

output "proxy_publish" {
  description = "Republish config for proxied producers keyed by webhook source key (bus, envelope source, event allowlist). Feed it to the webhook receiver you run."
  value       = local.proxy_publish
}

output "subscription_transformers" {
  description = "EventBridge input transformers per live subscription with a payload reshape, compiled here from the subscription YAML. Passed to the bus module verbatim."
  value       = local.subscription_transformers
}

output "landing_tables" {
  description = "Expected landing tables for bus-lane events, keyed source_name.table_name, each carrying the envelope sources and event types routed to it (one for a flat per-event-type table, the default, or several for a shared table). Empty until a warehouse-type subscription exists. Add a stream_arn to each and pass the result to the bus module as landing_targets."
  value       = local.landing_tables
}
