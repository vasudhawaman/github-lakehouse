output "bucket_name" {
  value = aws_s3_bucket.lake.bucket
}

output "snowflake_role_arn" {
  description = "Use as AWS_ROLE_ARN when creating the Snowflake storage integration"
  value       = aws_iam_role.snowflake.arn
}

output "pipeline_user" {
  description = "Create an access key for this user (console or CLI) and put it in .env"
  value       = aws_iam_user.pipeline.name
}
