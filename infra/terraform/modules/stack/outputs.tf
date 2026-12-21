output "table_name" {
  description = "Name of the OTP table (DYNAMODB_TABLE)."
  value       = module.otp_table.name
}

output "queue_name" {
  description = "Name of the delivery queue (SQS_QUEUE_NAME)."
  value       = module.queue.name
}

output "queue_url" {
  description = "URL of the delivery queue."
  value       = module.queue.url
}

output "worker_function_arn" {
  description = "ARN of the Lambda worker."
  value       = module.lambda_worker.function_arn
}

output "worker_policy" {
  description = "The least-privilege policy of the worker."
  value       = module.worker_role.policy_json
}
