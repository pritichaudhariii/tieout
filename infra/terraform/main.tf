# Infrastructure for running tieout on AWS. Validated in CI (terraform fmt + validate);
# never applied from this repository, so nothing here has been deployed.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "tieout" }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name" {
  type    = string
  default = "tieout"
}

variable "vpc_id" {
  type        = string
  description = "VPC for Aurora and the Glue connection."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "At least two private subnets in different AZs."
}

variable "nightly_cron" {
  type        = string
  default     = "cron(30 6 * * ? *)" # 06:30 UTC, after EDGAR's overnight index is complete
  description = "Schedule of the nightly workflow."
}

variable "tieout_wheel" {
  type        = string
  default     = "tieout-0.1.0-py3-none-any.whl"
  description = "Wheel uploaded to s3://<artifacts>/wheels/ by `make wheel`."
}

data "aws_caller_identity" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
  prefix  = "${var.name}-${local.account}"
}
