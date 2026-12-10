

resource "aws_s3_bucket" "data_lake" {
  bucket = "cdebite-unified-bucket"

  tags = {
    Team        = "Data Engineering"
    Environment = "Production"
    Service     = "CDEBite"
    Managed_by  = "Terraform"
  }
}

resource "aws_s3_bucket_versioning" "data_lake_versioning" {
  bucket = aws_s3_bucket.data_lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

