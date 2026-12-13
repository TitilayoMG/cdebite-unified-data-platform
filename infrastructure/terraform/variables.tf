
variable "databricks_role_name" {
  description = "IAM role name for Databricks S3 access"
  type        = string
  default     = "cdebite-databricks-s3-access"
}

# var.databricks_role_name

variable "external_location_name" {
  type    = string
  default = "raw-s3-external-location"
}

variable "aws_personal_profile" {
  type    = string
  default = "personal_unified-platform"
}

variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

variable "databricks_host" {
  type = string
}

variable "databricks_profile" {
  type    = string
  default = "DEV"
}

