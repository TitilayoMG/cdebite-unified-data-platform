terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }

    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}

# Configure the AWS Provider
# provider "aws" {
#   region = "eu-central-1"
#   profile = "cdebite-platform"

# }

provider "aws" {
  region  = var.aws_region
  profile = var.aws_personal_profile
}


provider "databricks" {
  alias   = "workspace"
  host    = var.databricks_host
  profile = var.databricks_profile
}

