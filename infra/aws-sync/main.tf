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

resource "aws_iam_user" "sync" {
  name = var.iam_user_name
}

# No aws_iam_access_key on purpose: the key is created by hand in the console
# so it never lands in Terraform state.
resource "aws_iam_user_policy" "sync" {
  name = "eve-sync-bucket-access"
  user = aws_iam_user.sync.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.sync.arn}/${var.prefix}/*"
      },
      {
        # ListBucket makes a missing key return 404 instead of 403.
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = aws_s3_bucket.sync.arn
        Condition = {
          StringLike = {
            "s3:prefix" = [var.prefix, "${var.prefix}/*"]
          }
        }
      },
    ]
  })
}
