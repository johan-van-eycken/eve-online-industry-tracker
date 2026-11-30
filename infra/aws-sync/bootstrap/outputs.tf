output "state_bucket_name" {
  description = "The value of bucket in the parent folder's backend.hcl"
  value       = aws_s3_bucket.state.bucket
}
