data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.name}-glue"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_access" {
  statement {
    sid     = "Lake"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
    resources = [
      aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*",
      aws_s3_bucket.artifacts.arn, "${aws_s3_bucket.artifacts.arn}/*",
    ]
  }
  statement {
    sid = "Catalog"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable",
      "glue:UpdateTable", "glue:GetPartitions",
    ]
    resources = [
      "arn:aws:glue:${var.region}:${local.account}:catalog",
      aws_glue_catalog_database.insider.arn,
      "arn:aws:glue:${var.region}:${local.account}:table/${aws_glue_catalog_database.insider.name}/*",
    ]
  }
  statement {
    sid       = "AuroraSecret"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_rds_cluster.positions.master_user_secret[0].secret_arn]
  }
}

resource "aws_iam_role_policy" "glue_access" {
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_access.json
}
