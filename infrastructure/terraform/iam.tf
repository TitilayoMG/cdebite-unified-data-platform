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