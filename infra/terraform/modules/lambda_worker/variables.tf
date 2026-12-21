variable "name" {
  description = "Name of the Lambda function."
  type        = string
}

variable "role_arn" {
  description = "ARN of the execution role (see the worker_role module)."
  type        = string
}

variable "package_path" {
  description = "Path to the zip containing the bootstrap binary built from cmd/lambda."
  type        = string
}

variable "architecture" {
  description = "CPU architecture the binary was built for."
  type        = string
  default     = "arm64"

  validation {
    condition     = contains(["arm64", "x86_64"], var.architecture)
    error_message = "architecture must be arm64 or x86_64."
  }
}

variable "memory_mb" {
  description = "Memory of the function, in MB."
  type        = number
  default     = 256
}

variable "timeout_seconds" {
  description = "Timeout of one invocation. Must not exceed the visibility timeout of the queue."
  type        = number
  default     = 25
}

variable "table_name" {
  description = "Name of the OTP table, passed to the function."
  type        = string
}

variable "queue_arn" {
  description = "ARN of the delivery queue that triggers the function."
  type        = string
}

variable "batch_size" {
  description = "Maximum number of messages per invocation."
  type        = number
  default     = 10
}

variable "batching_window_seconds" {
  description = "How long Lambda waits to fill a batch. Zero keeps OTP delivery immediate."
  type        = number
  default     = 0
}

variable "maximum_concurrency" {
  description = "Maximum concurrent invocations for this queue (2 to 1000), to protect the providers."
  type        = number
  default     = 10
}

variable "environment" {
  description = "Extra environment variables for the function."
  type        = map(string)
  default     = {}
}

variable "log_retention_days" {
  description = "Retention of the function's logs."
  type        = number
  default     = 30
}

variable "tags" {
  description = "Tags applied to the resources."
  type        = map(string)
  default     = {}
}
