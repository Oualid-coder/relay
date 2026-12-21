# The worker as a Lambda function triggered by the delivery queue.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0"
    }
  }
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/aws/lambda/${var.name}"
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

resource "aws_lambda_function" "this" {
  function_name = var.name
  role          = var.role_arn

  # cmd/lambda built for Linux as a file named "bootstrap", zipped.
  filename         = var.package_path
  source_code_hash = filebase64sha256(var.package_path)
  runtime          = "provided.al2023"
  handler          = "bootstrap"
  architectures    = [var.architecture]

  memory_size = var.memory_mb
  timeout     = var.timeout_seconds

  environment {
    variables = merge({
      DYNAMODB_TABLE = var.table_name
      LOG_LEVEL      = "info"
    }, var.environment)
  }

  # The function logs to /aws/lambda/<name>, the default group: creating it
  # first keeps its retention under Terraform's control and lets the role
  # do without logs:CreateLogGroup. The binary already logs in JSON (slog).
  depends_on = [aws_cloudwatch_log_group.this]

  tags = var.tags
}

resource "aws_lambda_event_source_mapping" "queue" {
  event_source_arn = var.queue_arn
  function_name    = aws_lambda_function.this.arn

  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.batching_window_seconds

  # The handler returns the ids of the records that failed: only those go
  # back to the queue. Without this, one failure would redeliver the whole
  # batch, successes included.
  function_response_types = ["ReportBatchItemFailures"]

  scaling_config {
    maximum_concurrency = var.maximum_concurrency
  }
}
