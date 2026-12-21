output "table_name" {
  description = "Name of the OTP table."
  value       = module.stack.table_name
}

output "queue_url" {
  description = "URL of the delivery queue."
  value       = module.stack.queue_url
}

output "worker_function_arn" {
  description = "ARN of the Lambda worker."
  value       = module.stack.worker_function_arn
}

output "worker_policy" {
  description = "The least-privilege policy of the worker."
  value       = module.stack.worker_policy
}
