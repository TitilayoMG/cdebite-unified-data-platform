
resource "aws_iam_role" "databricks_s3_role" {
  name               = var.databricks_role_name
  assume_role_policy = data.databricks_aws_unity_catalog_assume_role_policy.trust.json
}



resource "aws_iam_role_policy_attachment" "databricks_s3_attachment" {
  role       = aws_iam_role.databricks_s3_role.name
  policy_arn = aws_iam_policy.databricks_s3_policy.arn
}
