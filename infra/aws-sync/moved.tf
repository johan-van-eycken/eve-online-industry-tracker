# The first apply created these at the root. Moving them into the modules keeps
# the bucket, its data and the user (and its access key); without these blocks
# Terraform would destroy and recreate them. Safe to delete once every state
# that ever had the root addresses has been applied with this file.

moved {
  from = aws_s3_bucket.sync
  to   = module.s3_bucket.aws_s3_bucket.sync
}

moved {
  from = aws_s3_bucket_public_access_block.sync
  to   = module.s3_bucket.aws_s3_bucket_public_access_block.sync
}

moved {
  from = aws_s3_bucket_server_side_encryption_configuration.sync
  to   = module.s3_bucket.aws_s3_bucket_server_side_encryption_configuration.sync
}

moved {
  from = aws_s3_bucket_versioning.sync
  to   = module.s3_bucket.aws_s3_bucket_versioning.sync
}

moved {
  from = aws_s3_bucket_lifecycle_configuration.sync
  to   = module.s3_bucket.aws_s3_bucket_lifecycle_configuration.sync
}

moved {
  from = aws_iam_user.sync
  to   = module.iam.aws_iam_user.sync
}
