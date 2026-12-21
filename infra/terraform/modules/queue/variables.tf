variable "name" {
  description = "Name of the queue. The dead-letter queue is named <name>-dlq."
  type        = string
}

variable "visibility_timeout_seconds" {
  description = "How long a received message stays hidden. Must cover the handling of a message, and be at least the timeout of a Lambda consumer."
  type        = number
  default     = 30
}

variable "message_retention_seconds" {
  description = "How long an undelivered message is kept. An OTP lives 10 minutes, so there is no point keeping it much longer."
  type        = number
  default     = 900
}

variable "dead_letter_retention_seconds" {
  description = "How long messages are kept in the dead-letter queue for inspection."
  type        = number
  default     = 345600 # 4 days
}

variable "max_receive_count" {
  description = "Number of receives after which a message is moved to the dead-letter queue."
  type        = number
  default     = 5
}

variable "encrypted" {
  description = "Encrypt messages at rest with SQS-managed keys. Disable only for emulators that do not support it."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Tags applied to the queues."
  type        = map(string)
  default     = {}
}
