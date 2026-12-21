# Local environment: the full stack applied to an AWS API emulator (Moto,
# docker compose service "moto"), with the state stored in the S3 emulator
# and locked natively.
#
# Terraform runs in a container attached to the compose network (see
# scripts/tf.sh), hence the service names in the endpoints.

terraform {
  required_version = "1.17.3"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.74.0"
    }
  }

  backend "s3" {
    bucket = "relay-tfstate"
    key    = "local/terraform.tfstate"
    region = "us-east-1"

    # S3-native state locking: Terraform creates <key>.tflock with a
    # conditional write (If-None-Match), which fails if another run holds
    # the lock. No DynamoDB lock table is needed.
    use_lockfile = true

    # Emulator specifics. Credentials come from the environment.
    endpoints                   = { s3 = "http://s3:7070" }
    use_path_style              = true
    skip_credentials_validation = true
    skip_metadata_api_check     = true
    skip_requesting_account_id  = true
  }
}

provider "aws" {
  region = "eu-west-1"

  # The emulator accepts any credentials and knows nothing about accounts.
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    dynamodb = var.emulator_endpoint
    iam      = var.emulator_endpoint
    lambda   = var.emulator_endpoint
    logs     = var.emulator_endpoint
    sqs      = var.emulator_endpoint
    sts      = var.emulator_endpoint
  }
}

module "stack" {
  source = "../../modules/stack"

  prefix              = var.prefix
  worker_package_path = var.worker_package_path
  # Lets `terraform destroy` clean the emulator.
  deletion_protection = false
}
