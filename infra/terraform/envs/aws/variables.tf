variable "region" {
  description = "AWS region."
  type        = string
  default     = "eu-west-1"
}

variable "prefix" {
  description = "Prefix of the resource names."
  type        = string
  default     = "relay"
}

variable "worker_package_path" {
  description = "Path to the zip of the Lambda worker (bootstrap binary built from cmd/lambda)."
  type        = string
}
