variable "name" {
  description = "Name of the table."
  type        = string
}

variable "point_in_time_recovery" {
  description = "Enable point-in-time recovery. Disable only for emulators that do not support it."
  type        = bool
  default     = true
}

variable "deletion_protection" {
  description = "Protect the table against accidental deletion."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Tags applied to the table."
  type        = map(string)
  default     = {}
}
