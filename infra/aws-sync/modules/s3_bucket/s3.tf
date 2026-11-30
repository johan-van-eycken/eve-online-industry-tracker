# -----------------------------------------------------------------------------
# S3 — sync bucket
# -----------------------------------------------------------------------------

# Holds the database snapshots, the manifest and the lock of the sync. Private,
# encrypted and versioned: a bad upload can be undone from a noncurrent version
# for 3 days, after which the lifecycle rule below removes it.
resource "aws_s3_bucket" "sync" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_public_access_block" "sync" {
  bucket                  = aws_s3_bucket.sync.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "sync" {
  bucket = aws_s3_bucket.sync.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "sync" {
  bucket = aws_s3_bucket.sync.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "sync" {
  bucket = aws_s3_bucket.sync.id

  rule {
    id     = "expire-old-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 3
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  depends_on = [aws_s3_bucket_versioning.sync]
}
