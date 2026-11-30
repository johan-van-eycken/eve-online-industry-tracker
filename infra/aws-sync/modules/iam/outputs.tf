output "user_name" {
  description = "Name of the sync user"
  value       = aws_iam_user.sync.name
}

output "sync_role_arn" {
  description = "ARN of the sync role the app assumes"
  value       = aws_iam_role.sync.arn
}
