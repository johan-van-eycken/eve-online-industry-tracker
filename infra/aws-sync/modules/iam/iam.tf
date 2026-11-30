# -----------------------------------------------------------------------------
# IAM — sync role and the user that assumes it
# -----------------------------------------------------------------------------

# The app's access key belongs to this user. The user itself can only assume
# the sync role below; every S3 permission lives on the role. No
# aws_iam_access_key on purpose: the key is created by hand so it never lands
# in Terraform state.
resource "aws_iam_user" "sync" {
  name = var.iam_user_name
}

# Role the app works under. The AWS CLI profile named in sync.aws_profile sets
# role_arn + source_profile, and boto3 assumes it by itself.
resource "aws_iam_role" "sync" {
  name        = "${var.application_name}-sync-${var.environment}"
  description = "Database sync of the EVE Online Industry Tracker: snapshots, manifest and lock under ${var.prefix}/"

  assume_role_policy = data.aws_iam_policy_document.sync_trust.json
}

data "aws_iam_policy_document" "sync_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [aws_iam_user.sync.arn]
    }
  }
}

# What the sync does in the bucket: read, write and delete objects under the
# prefix (snapshots, manifest, lock). ListBucket is needed so a missing key
# returns 404 instead of 403; the bucket is dedicated to the sync, so listing
# it reveals only sync objects.
data "aws_iam_policy_document" "sync_bucket" {
  statement {
    sid       = "SyncObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${var.bucket_arn}/${var.prefix}/*"]
  }

  statement {
    sid       = "ListSyncBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.bucket_arn]
  }
}

resource "aws_iam_policy" "sync_bucket" {
  name        = "${var.application_name}-sync-bucket-${var.environment}"
  description = "Objects under ${var.prefix}/ in the sync bucket"
  policy      = data.aws_iam_policy_document.sync_bucket.json
}

resource "aws_iam_role_policy_attachment" "sync_bucket" {
  role       = aws_iam_role.sync.name
  policy_arn = aws_iam_policy.sync_bucket.arn
}

# The user's only permission: assuming the sync role.
data "aws_iam_policy_document" "assume_sync_role" {
  statement {
    effect    = "Allow"
    actions   = ["sts:AssumeRole"]
    resources = [aws_iam_role.sync.arn]
  }
}

resource "aws_iam_policy" "assume_sync_role" {
  name        = "${var.application_name}-assume-sync-role-${var.environment}"
  description = "Lets the sync user assume the sync role, nothing else"
  policy      = data.aws_iam_policy_document.assume_sync_role.json
}

resource "aws_iam_user_policy_attachment" "assume_sync_role" {
  user       = aws_iam_user.sync.name
  policy_arn = aws_iam_policy.assume_sync_role.arn
}
