terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

provider "aws" {
  region = "ap-southeast-2"
}

data "aws_caller_identity" "current" {}

module "config" {
  source           = "../../modules/config"
  source_directory = "${path.module}/broker"
  bus_name         = "busker-example"
}

# One Firehose stream per landing table is yours to build; busker only routes to it.
variable "landing_streams" {
  description = "Firehose stream ARN per landing table, keyed like module.config.landing_tables"
  type        = map(string)
  default     = {}
}

module "bus" {
  source = "../../modules/bus"

  name                       = "busker-example"
  aws_account_id             = data.aws_caller_identity.current.account_id
  producers                  = module.config.producers
  destinations               = module.config.destinations
  subscriptions              = module.config.subscriptions
  subscription_transformers  = module.config.subscription_transformers
  proxy_publisher_role_names = ["webhook-receiver"]

  landing_targets = {
    for key, table in module.config.landing_tables :
    key => merge(table, { stream_arn = var.landing_streams[key] })
    if contains(keys(var.landing_streams), key)
  }
}

output "landing_tables" {
  value = module.config.landing_tables
}

output "proxy_publish" {
  value = module.config.proxy_publish
}
