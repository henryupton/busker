variable "name" {
  description = "Bus name; prefixes every compiled resource"
  type        = string
  default     = "event-broker"
}

variable "producers" {
  description = "Broker producers keyed by name, from the config module"
  type        = any
}

variable "destinations" {
  description = "Broker destinations keyed by name, from the config module"
  type        = any
}

variable "subscriptions" {
  description = "Broker subscriptions keyed by name, from the config module"
  type        = any
}

variable "landing_targets" {
  description = "Landing leg: the config module's landing_tables, each with the Firehose stream_arn that table lands through. Empty when no warehouse subscription exists."
  type = map(object({
    sources     = list(string)
    event_types = list(string)
    stream_arn  = string
  }))
  default = {}
}

variable "subscription_transformers" {
  description = "EventBridge input transformers keyed by subscription name, compiled by the config module from each subscription's payload reshape. Subscriptions without a reshape are simply absent."
  type = map(object({
    input_paths    = map(string)
    input_template = string
  }))
  default = {}
}

variable "proxy_publisher_role_names" {
  description = "IAM role names granted events:PutEvents for proxied (webhook_receiver) producers"
  type        = list(string)
  default     = []
}

variable "aws_account_id" {
  description = "Account id for the EventBridge service-principal confused-deputy guard (provider context stays at the root)"
  type        = string
}
