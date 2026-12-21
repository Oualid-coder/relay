variable "prefix" {
  description = "Prefix of the resource names."
  type        = string
}

variable "worker_package_path" {
  description = "Path to the zip of the Lambda worker (bootstrap binary built from cmd/lambda)."
  type        = string
}

variable "worker_timeout_seconds" {
  description = "Timeout of one worker invocation."
  type        = number
  default     = 25
}

variable "deletion_protection" {
  description = "Protect the table against accidental deletion."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Tags applied to every resource."
  type        = map(string)
  default     = {}
}
