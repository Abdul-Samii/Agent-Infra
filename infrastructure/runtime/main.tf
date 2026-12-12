variable "suffix" {
  type = string
  validation {
    condition     = can(regex("^[a-z0-9]{6,12}$", var.suffix))
    error_message = "Use 6 to 12 lowercase letters or digits."
  }
}

variable "availability_zones" {
  type = tuple([string, string])
  validation {
    condition     = var.availability_zones[0] != var.availability_zones[1]
    error_message = "Provide two different availability zones."
  }
}

variable "worker_image" {
  type = string
  validation {
    condition     = can(regex("^[0-9]{12}\\.dkr\\.ecr\\.[a-z0-9-]+\\.amazonaws\\.com/agentinfra-sandbox-worker@sha256:[a-f0-9]{64}$", var.worker_image))
    error_message = "Use the immutable digest from the AgentInfra ECR repository."
  }
}

variable "desired_count" {
  type    = number
  default = 0
  validation {
    condition     = contains([0, 1, 2], var.desired_count)
    error_message = "Desired count must be zero, one, or two."
  }
}

locals {
  name = "agentinfra-sandbox-${var.suffix}"
}

resource "aws_vpc" "runtime" {
  cidr_block           = "10.80.0.0/24"
  enable_dns_hostnames = true
  tags                 = { Name = local.name }
}

resource "aws_subnet" "worker" {
  count             = 2
  vpc_id            = aws_vpc.runtime.id
  cidr_block        = cidrsubnet(aws_vpc.runtime.cidr_block, 2, count.index)
  availability_zone = var.availability_zones[count.index]
  tags              = { Name = "${local.name}-${count.index}" }
}

resource "aws_internet_gateway" "worker" {
  vpc_id = aws_vpc.runtime.id
  tags   = { Name = local.name }
}

resource "aws_route_table" "worker" {
  vpc_id = aws_vpc.runtime.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.worker.id
  }
  tags = { Name = local.name }
}

resource "aws_route_table_association" "worker" {
  count          = 2
  subnet_id      = aws_subnet.worker[count.index].id
  route_table_id = aws_route_table.worker.id
}

resource "aws_security_group" "worker" {
  name   = local.name
  vpc_id = aws_vpc.runtime.id
  egress {
    protocol    = "tcp"
    from_port   = 443
    to_port     = 443
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_dynamodb_table" "state" {
  name         = "${local.name}-state"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
}

resource "aws_sqs_queue" "dead" {
  name                      = "${local.name}-dead"
  message_retention_seconds = 604800
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "jobs" {
  name                       = "${local.name}-jobs"
  visibility_timeout_seconds = 45
  receive_wait_time_seconds  = 10
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead.arn
    maxReceiveCount     = 8
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "dead" {
  queue_url = aws_sqs_queue.dead.url
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.jobs.arn]
  })
}

resource "aws_s3_bucket" "artifacts" {
  bucket = "${local.name}-artifacts"
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    id     = "expire-ephemeral-audit-artifacts"
    status = "Enabled"
    filter { prefix = "artifacts/" }
    expiration { days = 7 }
  }
}

resource "aws_s3_bucket_policy" "tls" {
  bucket = aws_s3_bucket.artifacts.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.artifacts.arn, "${aws_s3_bucket.artifacts.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

resource "aws_cloudwatch_log_group" "worker" {
  name              = "/ecs/${local.name}"
  retention_in_days = 7
}

resource "aws_ecs_cluster" "worker" {
  name = local.name
}

locals {
  ecs_trust = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id } }
    }]
  })
}

resource "aws_iam_role" "worker" {
  name               = "${local.name}-worker"
  assume_role_policy = local.ecs_trust
}

resource "aws_iam_role" "execution" {
  name               = "${local.name}-execution"
  assume_role_policy = local.ecs_trust
}

resource "aws_iam_role_policy" "worker" {
  role = aws_iam_role.worker.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:PutItem"]
        Resource = aws_dynamodb_table.state.arn
      },
      {
        Effect = "Allow"
        Action = [
          "sqs:GetQueueUrl", "sqs:ReceiveMessage", "sqs:DeleteMessage",
          "sqs:ChangeMessageVisibility"
        ]
        Resource = aws_sqs_queue.jobs.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${aws_s3_bucket.artifacts.arn}/artifacts/*"
      }
    ]
  })
}

resource "aws_iam_role_policy" "execution" {
  role = aws_iam_role.execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      {
        Effect   = "Allow"
        Action   = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
        Resource = "arn:aws:ecr:${var.region}:${var.account_id}:repository/agentinfra-sandbox-worker"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.worker.arn}:log-stream:*"
      }
    ]
  })
}

resource "aws_ecs_task_definition" "worker" {
  family                   = local.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.worker.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  lifecycle {
    precondition {
      condition     = startswith(var.worker_image, "${var.account_id}.dkr.ecr.${var.region}.amazonaws.com/")
      error_message = "The worker image must belong to the approved account and region."
    }
  }

  container_definitions = jsonencode([{
    name                   = "agentinfra-worker"
    image                  = var.worker_image
    command                = ["worker"]
    essential              = true
    readonlyRootFilesystem = true
    user                   = "10001:10001"
    environment = [
      { name = "AGENTINFRA_BACKEND", value = "aws" },
      { name = "AGENTINFRA_AWS_REGION", value = var.region },
      { name = "AGENTINFRA_AWS_TABLE", value = aws_dynamodb_table.state.name },
      { name = "AGENTINFRA_AWS_QUEUE", value = aws_sqs_queue.jobs.name },
      { name = "AGENTINFRA_AWS_DEAD_LETTER", value = aws_sqs_queue.dead.name },
      { name = "AGENTINFRA_AWS_BUCKET", value = aws_s3_bucket.artifacts.bucket }
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.worker.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "worker"
      }
    }
  }])
}

resource "aws_ecs_service" "worker" {
  name                               = local.name
  cluster                            = aws_ecs_cluster.worker.id
  task_definition                    = aws_ecs_task_definition.worker.arn
  desired_count                      = var.desired_count
  launch_type                        = "FARGATE"
  deployment_maximum_percent         = 100
  deployment_minimum_healthy_percent = 0
  network_configuration {
    subnets          = aws_subnet.worker[*].id
    security_groups  = [aws_security_group.worker.id]
    assign_public_ip = true
  }
}

output "worker_resources" {
  value = {
    table     = aws_dynamodb_table.state.name
    queue     = aws_sqs_queue.jobs.name
    dlq       = aws_sqs_queue.dead.name
    bucket    = aws_s3_bucket.artifacts.bucket
    cluster   = aws_ecs_cluster.worker.name
    service   = aws_ecs_service.worker.name
    task      = aws_ecs_task_definition.worker.arn
    log_group = aws_cloudwatch_log_group.worker.name
  }
}

resource "aws_iam_policy" "operator" {
  name = "${local.name}-operator"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:Scan", "dynamodb:PutItem"]
        Resource = aws_dynamodb_table.state.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:GetQueueUrl", "sqs:SendMessage"]
        Resource = aws_sqs_queue.jobs.arn
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:GetQueueUrl", "sqs:ReceiveMessage"]
        Resource = aws_sqs_queue.dead.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.artifacts.arn}/artifacts/*"
      }
    ]
  })
}

output "operator_policy_arn" {
  value = aws_iam_policy.operator.arn
}
