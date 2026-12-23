variable "source_directory" {
  description = "Environment slice of the broker config to parse (broker/<env>)"
  type        = string
}

variable "bus_name" {
  description = "Bus name, stamped into proxy_publish entries so the webhook receiver config needs nothing from the bus module"
  type        = string
}
