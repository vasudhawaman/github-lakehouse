variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "project" {
  type    = string
  default = "gh-lakehouse"
}

variable "bucket_name" {
  type        = string
  description = "Globally unique S3 bucket name"
}

variable "raw_prefix" {
  type    = string
  default = "raw"
}

variable "raw_expiration_days" {
  type        = number
  default     = 30
  description = "Raw files expire after N days (cost control)"
}

# --- Step 2 of the two-phase apply: values printed by `DESC INTEGRATION GH_S3_INT` ---
variable "snowflake_iam_user_arn" {
  type    = string
  default = ""
}

variable "snowflake_external_id" {
  type    = string
  default = ""
}

# --- Optional: only for LOAD_MODE=snowpipe (from SHOW PIPES -> notification_channel) ---
variable "snowflake_sqs_arn" {
  type    = string
  default = ""
}

variable "budget_limit_usd" {
  type    = number
  default = 5
}

variable "alert_email" {
  type        = string
  default     = ""
  description = "Set to enable an AWS budget alert"
}
