output "bucket_name" {
  description = "Sync bucket, the value of sync.bucket in secret.json"
  value       = module.s3_bucket.bucket_name
}

output "iam_user_name" {
  description = "IAM user to create the access key for (by hand, so it never lands in state)"
  value       = module.iam.user_name
}

output "sync_role_arn" {
  description = "Role the app assumes: role_arn of the AWS CLI profile named in sync.aws_profile"
  value       = module.iam.sync_role_arn
}
