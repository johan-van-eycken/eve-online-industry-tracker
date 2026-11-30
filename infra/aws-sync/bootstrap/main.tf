# Applied once by hand, before the sync Terraform in the parent folder. It
# creates the bucket that holds that Terraform's state. Its own state stays
# local (terraform.tfstate here, gitignored): the state bucket can't hold the
# state of the thing that creates it.

terraform {
  required_version = "~> 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile

  default_tags {
    tags = {
      Application = "${var.application_name}-terraform-state"
      Terraform   = "true"
      Repository  = "https://github.com/johan-van-eycken/eve-online-industry-tracker/"
    }
  }
}

# -----------------------------------------------------------------------------
# S3 — Terraform state bucket
# -----------------------------------------------------------------------------

# Versioned so an earlier state can be restored after a bad apply; the S3
# backend's lock file (use_lockfile) lives here too.
resource "aws_s3_bucket" "state" {
  bucket = var.state_bucket_name

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Old state versions are kept 90 days: long enough to recover from a bad apply,
# without keeping every state forever.
resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id

  rule {
    id     = "expire-old-state-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 90
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  depends_on = [aws_s3_bucket_versioning.state]
}
