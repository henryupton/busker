output "bus_name" {
  description = "Name of the broker bus"
  value       = aws_cloudwatch_event_bus.this.name
}

output "bus_arn" {
  description = "ARN of the broker bus"
  value       = aws_cloudwatch_event_bus.this.arn
}

output "api_destination_arns" {
  description = "ARNs of the compiled API destinations, keyed by destination name"
  value       = { for name, destination in aws_cloudwatch_event_api_destination.this : name => destination.arn }
}
