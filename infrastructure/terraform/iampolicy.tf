# resource "aws_iam_user" "cdebite_user" {
#   name = "cdebite-de-user"
# }

# resource "aws_iam_user_policy_attachment" "s3_full_access" {
#   user       = aws_iam_user.cdebite_user.name
#   policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
# }

# resource "aws_iam_access_key" "cdebite_user_key" {
#   user = aws_iam_user.cdebite_user.name
# }





data "databricks_aws_unity_catalog_assume_role_policy" "trust" {
  aws_account_id = data.aws_caller_identity.current.account_id
  role_name      = var.databricks_role_name

  external_id = databricks_storage_credential.s3_credential.aws_iam_role[0].external_id
}


data "databricks_aws_unity_catalog_policy" "s3_access" {
  aws_account_id = data.aws_caller_identity.current.account_id
  bucket_name    = aws_s3_bucket.data_lake.id
  role_name      = var.databricks_role_name
}



resource "aws_iam_policy" "databricks_s3_policy" {
  name   = "cdebite-databricks-s3-access-policy"
  policy = data.databricks_aws_unity_catalog_policy.s3_access.json
}
