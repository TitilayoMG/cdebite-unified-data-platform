terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

# Configure the AWS Provider
# provider "aws" {
#   region = "eu-central-1"
#   profile = "cdebite-platform"

# }

provider "aws" {
  region  = "eu-central-1"
  profile = "personal_unified-platform"
}