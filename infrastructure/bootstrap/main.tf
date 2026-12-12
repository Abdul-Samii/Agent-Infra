resource "aws_ecr_repository" "worker" {
  name                 = "agentinfra-sandbox-worker"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

output "repository_url" {
  value = aws_ecr_repository.worker.repository_url
}
