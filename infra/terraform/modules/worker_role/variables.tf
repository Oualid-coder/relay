variable "name" {
  description = "Name of the IAM role."
  type        = string
}

variable "table_arn" {
  description = "ARN of the OTP table the worker reads and updates."
  type        = string
}

variable "queue_arn" {
  description = "ARN of the delivery queue the worker consumes."
  type        = string
}

variable "log_group_arn" {
  description = "ARN of the CloudWatch log group the worker writes to."
  type        = string
}

variable "tags" {
  description = "Tags applied to the role."
  type        = map(string)
  default     = {}
}
