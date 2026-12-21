# Least-privilege IAM role for the worker running as a Lambda function:
# exactly the calls the code makes, on exactly the resources it uses.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0"
    }
  }
}

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "worker" {
  # DeliverOTP: read the OTP, claim and record the delivery, append attempts.
  # No Scan, no Query, no DeleteItem, no table management.
  statement {
    sid       = "OtpTable"
    actions   = ["dynamodb:GetItem", "dynamodb:UpdateItem", "dynamodb:PutItem"]
    resources = [var.table_arn]
  }

  # What an SQS event source mapping needs to poll and delete on behalf of
  # the function. No SendMessage: the worker never publishes.
  statement {
    sid       = "DeliveryQueue"
    actions   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
    resources = [var.queue_arn]
  }

  # Write to its own log group only (the group itself is created by
  # Terraform, so logs:CreateLogGroup is not granted).
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${var.log_group_arn}:*"]
  }
}

resource "aws_iam_role" "this" {
  name               = var.name
  assume_role_policy = data.aws_iam_policy_document.assume.json
  tags               = var.tags
}

resource "aws_iam_role_policy" "worker" {
  name   = "worker"
  role   = aws_iam_role.this.id
  policy = data.aws_iam_policy_document.worker.json
}
