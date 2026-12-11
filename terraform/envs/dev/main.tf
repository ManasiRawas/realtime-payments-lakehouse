terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
  # Remote state for teams: uncomment and point at an existing bucket and lock table.
  # backend "s3" {
  #   bucket       = "my-terraform-state"
  #   key          = "payments-lakehouse/dev.tfstate"
  #   region       = "eu-west-2"
  #   use_lockfile = true
  # }
}

provider "aws" {
  region = var.region
  default_tags { tags = local.tags }
}

locals {
  name = "paystream-${var.environment}"
  tags = { project = "realtime-payments-lakehouse", environment = var.environment, managed_by = "terraform" }
}

resource "random_id" "suffix" { byte_length = 3 }

module "storage" {
  source        = "../../modules/storage"
  name          = local.name
  suffix        = random_id.suffix.hex
  force_destroy = var.environment != "prod"
}

module "catalog" {
  source     = "../../modules/catalog"
  name       = local.name
  bucket     = module.storage.bucket
  bucket_arn = module.storage.bucket_arn
}

module "streaming" {
  source     = "../../modules/streaming"
  name       = local.name
  enabled    = var.enable_msk
  vpc_id     = var.vpc_id
  vpc_cidr   = var.vpc_cidr
  subnet_ids = var.subnet_ids
}

module "compute" {
  source          = "../../modules/compute"
  name            = local.name
  bucket_arn      = module.storage.bucket_arn
  msk_cluster_arn = module.streaming.cluster_arn
}

# Cost guardrail: e-mail when forecast monthly spend passes the limit.
resource "aws_budgets_budget" "monthly" {
  count        = var.budget_email == null ? 0 : 1
  name         = "${local.name}-monthly"
  budget_type  = "COST"
  limit_amount = var.monthly_budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  cost_filter {
    name   = "TagKeyValue"
    values = ["user:project$realtime-payments-lakehouse"]
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }
}
