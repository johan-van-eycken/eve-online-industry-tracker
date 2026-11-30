variable "application_name" {
  description = "name of the application"
  type        = string
}

variable "environment" {
  description = "environment name"
  type        = string
}

variable "iam_user_name" {
  description = "IAM user whose access key the app uses"
  type        = string
}

variable "bucket_arn" {
  description = "ARN of the sync bucket"
  type        = string
}

variable "prefix" {
  description = "Key prefix inside the bucket that the sync role may access"
  type        = string
}
