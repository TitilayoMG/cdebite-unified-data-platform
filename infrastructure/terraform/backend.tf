
terraform {
  backend "s3" {
    bucket       = "cdebite-unified-lake"
    key          = "terraform/state/production.tfstate"
    profile      = "personal_unified-platform"
    use_lockfile = true
    region       = "eu-central-1"
  }
}