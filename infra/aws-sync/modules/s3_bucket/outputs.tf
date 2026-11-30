output "bucket_name" {
  description = "Name of the sync bucket"
  value       = aws_s3_bucket.sync.bucket
}

output "bucket_arn" {
  description = "ARN of the sync bucket, scoped into the sync role's policy"
  value       = aws_s3_bucket.sync.arn
}
