
terraform {
  backend "s3" {
    bucket       = "cdebite-unified-bucket"
    key          = "terraform/state/production.tfstate"
    use_lockfile = true
    region       = "eu-central-1"
  }
}