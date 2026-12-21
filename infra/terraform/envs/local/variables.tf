variable "prefix" {
  description = "Prefix of the resource names."
  type        = string
  default     = "relay"
}

variable "emulator_endpoint" {
  description = "Endpoint of the AWS API emulator on the compose network."
  type        = string
  default     = "http://moto:5000"
}

variable "worker_package_path" {
  description = "Path to the zip of the Lambda worker, built by `make lambda-zip`."
  type        = string
  default     = "../../build/worker.zip"
}
