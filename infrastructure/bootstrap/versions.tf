terraform {
  required_version = "~> 1.13"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.25.0"
    }
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]

  default_tags {
    tags = {
      Project     = "agentinfra"
      Environment = "sandbox"
      Owner       = var.owner
      ExpiresAt   = var.expires_at
    }
  }
}

variable "account_id" {
  type = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Use an explicit 12-digit sandbox account ID."
  }
}

variable "region" {
  type    = string
  default = "eu-west-3"
}

variable "owner" {
  type = string
}

variable "expires_at" {
  type = string
  validation {
    condition     = can(formatdate("YYYY", var.expires_at))
    error_message = "Provide an RFC 3339 expiration timestamp."
  }
}
