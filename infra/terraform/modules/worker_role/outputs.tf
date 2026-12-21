output "arn" {
  description = "ARN of the role."
  value       = aws_iam_role.this.arn
}

output "policy_json" {
  description = "The least-privilege policy attached to the role."
  value       = data.aws_iam_policy_document.worker.json
}
