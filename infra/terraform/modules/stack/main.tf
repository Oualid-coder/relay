# Everything relay needs on AWS: the table, the queue, and the worker as a
# Lambda function with its least-privilege role. Environments instantiate
# this module with their own provider and backend.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0"
    }
  }
}

module "queue" {
  source = "../queue"

  name = "${var.prefix}-deliveries"
  # Lambda requires the visibility timeout to be at least the function
  # timeout; AWS recommends six times as much.
  visibility_timeout_seconds = 6 * var.worker_timeout_seconds
  tags                       = var.tags
}

module "otp_table" {
  source = "../otp_table"

  name                = var.prefix
  deletion_protection = var.deletion_protection
  tags                = var.tags
}

module "worker_role" {
  source = "../worker_role"

  name          = "${var.prefix}-worker"
  table_arn     = module.otp_table.arn
  queue_arn     = module.queue.arn
  log_group_arn = module.lambda_worker.log_group_arn
  tags          = var.tags
}

module "lambda_worker" {
  source = "../lambda_worker"

  name            = "${var.prefix}-worker"
  role_arn        = module.worker_role.arn
  package_path    = var.worker_package_path
  timeout_seconds = var.worker_timeout_seconds
  table_name      = module.otp_table.name
  queue_arn       = module.queue.arn
  tags            = var.tags
}
