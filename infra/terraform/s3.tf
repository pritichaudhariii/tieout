resource "aws_s3_bucket" "lake" {
  bucket = "${local.prefix}-lake" # landing/, warehouse/ (Iceberg), quarantine/
}

resource "aws_s3_bucket" "artifacts" {
  bucket = "${local.prefix}-artifacts" # glue scripts, the tieout wheel, Athena results
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-quarantine"
    status = "Enabled"
    filter {
      prefix = "quarantine/"
    }
    expiration {
      days = 90
    }
  }
}

resource "aws_s3_object" "glue_scripts" {
  for_each = toset(["ingest_filings.py", "load_positions.py"])
  bucket   = aws_s3_bucket.artifacts.id
  key      = "glue/${each.value}"
  source   = "${path.module}/../../glue/${each.value}"
  etag     = filemd5("${path.module}/../../glue/${each.value}")
}
