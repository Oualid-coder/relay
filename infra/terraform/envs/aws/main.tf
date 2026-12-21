# Real AWS environment. It is validated in CI but has never been applied:
# this project runs on emulators only.

terraform {
  required_version = "1.17.3"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.74.0"
    }
  }

  # Bucket and region are supplied at init time:
  #   terraform init -backend-config="bucket=<state bucket>" -backend-config="region=<region>"
  backend "s3" {
    key          = "relay/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region
}

module "stack" {
  source = "../../modules/stack"

  prefix              = var.prefix
  worker_package_path = var.worker_package_path

  tags = {
    Project   = "relay"
    ManagedBy = "terraform"
  }
}
