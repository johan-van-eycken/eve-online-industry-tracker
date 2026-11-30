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
  description = "name of the application, used in tags"
  type        = string
  default     = "eve-online-industry-tracker"
}

variable "state_bucket_name" {
  description = "Globally unique name of the Terraform state bucket"
  type        = string
}
