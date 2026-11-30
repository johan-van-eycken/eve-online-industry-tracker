variable "aws_profile" {
  description = "AWS CLI profile to deploy with. Must be your personal profile, never a work/default one."
  type        = string
}

variable "region" {
  description = "AWS region for the bucket."
  type        = string
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name."
  type        = string
}

variable "prefix" {
  description = "Key prefix inside the bucket that the sync user may access."
  type        = string
  default     = "eve-industry-tracker"
}

variable "iam_user_name" {
  description = "Name of the IAM user the app syncs with."
  type        = string
  default     = "eve-sync"
}
