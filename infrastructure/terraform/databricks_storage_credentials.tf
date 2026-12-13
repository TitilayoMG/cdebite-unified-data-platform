
data "aws_caller_identity" "current" {}

# locals {
#   databricks_role_name = "databricks-s3-access"
# }

resource "databricks_storage_credential" "s3_credential" {
  provider = databricks.workspace

  name = "s3-storage-credential"

  aws_iam_role {
    role_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.databricks_role_name}"
  }

  comment = "Storage credential for accessing raw S3 data"
}

