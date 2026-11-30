provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile

  default_tags {
    tags = {
      Application = var.application_name
      Stage       = var.environment
      Terraform   = "true"
      Repository  = "https://github.com/johan-van-eycken/eve-online-industry-tracker/"
    }
  }
}

terraform {
  # Partial config: the bucket and profile are per user, so they live in a
  # gitignored backend.hcl (see backend.hcl.example), passed with
  # `terraform init -backend-config=backend.hcl`. The state bucket comes from bootstrap/.
  backend "s3" {}
}

module "s3_bucket" {
  source      = "./modules/s3_bucket"
  bucket_name = var.bucket_name
}

module "iam" {
  source           = "./modules/iam"
  application_name = var.application_name
  environment      = var.environment
  iam_user_name    = var.iam_user_name
  bucket_arn       = module.s3_bucket.bucket_arn
  prefix           = var.prefix
}
