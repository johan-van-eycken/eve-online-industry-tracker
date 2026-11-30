variable "aws_profile" {
  description = "AWS CLI profile to deploy with. Must be your personal profile, never a work/default one; required so nothing falls back to AWS_PROFILE."
  type        = string
}

variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "eu-west-1"
}

variable "application_name" {
  description = "name of the application, used in resource names and tags"
  type        = string
  default     = "eve-online-industry-tracker"
}

variable "environment" {
  description = "environment name, used in resource names and tags"
  type        = string
  default     = "prod"
}

variable "bucket_name" {
  description = "Globally unique name of the sync bucket"
  type        = string
}

variable "prefix" {
  description = "Key prefix inside the bucket that the sync role may access; must equal sync.prefix in secret.json"
  type        = string
  default     = "eve-industry-tracker"
}

variable "iam_user_name" {
  description = "IAM user whose access key the app uses; it may only assume the sync role"
  type        = string
  default     = "eve-sync"
}
