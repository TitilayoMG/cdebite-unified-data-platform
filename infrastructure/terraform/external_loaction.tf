

resource "databricks_external_location" "raw_s3_location" {
  provider = databricks.workspace
  name     = var.external_location_name
  url      = "s3://${aws_s3_bucket.data_lake.id}/"

  credential_name = databricks_storage_credential.s3_credential.id

  comment   = "External location for raw source data"
  read_only = true
  depends_on = [
    aws_iam_role_policy_attachment.databricks_s3_attachment
  ]
}
