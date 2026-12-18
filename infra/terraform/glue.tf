resource "aws_glue_catalog_database" "insider" {
  name        = "insider"
  description = "SEC Form 4 insider filings as Iceberg tables (created by the ingest job)."
}

locals {
  lake      = "s3://${aws_s3_bucket.lake.bucket}"
  artifacts = "s3://${aws_s3_bucket.artifacts.bucket}"
  iceberg_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.glue_catalog.warehouse=${local.lake}/warehouse/",
    "spark.sql.defaultCatalog=glue_catalog",
  ])
  common_args = {
    "--datalake-formats"          = "iceberg"
    "--conf"                      = local.iceberg_conf
    "--additional-python-modules" = "${local.artifacts}/wheels/${var.tieout_wheel},great-expectations==1.25.0,psycopg[binary]==3.3.10"
    "--enable-metrics"            = "true"
    "--enable-job-insights"       = "true"
    "--TempDir"                   = "${local.artifacts}/tmp/"
  }
}

resource "aws_glue_job" "ingest_filings" {
  name              = "${var.name}-ingest-filings"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 60
  command {
    script_location = "${local.artifacts}/glue/ingest_filings.py"
    python_version  = "3"
  }
  default_arguments = merge(local.common_args, {
    "--job-bookmark-option" = "job-bookmark-enable"
    "--landing_path"        = "${local.lake}/landing/"
    "--quarantine_bucket"   = aws_s3_bucket.lake.bucket
  })
}

resource "aws_glue_connection" "aurora" {
  name            = "${var.name}-aurora"
  connection_type = "NETWORK"
  physical_connection_requirements {
    availability_zone      = data.aws_subnet.first.availability_zone
    subnet_id              = var.private_subnet_ids[0]
    security_group_id_list = [aws_security_group.glue.id]
  }
}

resource "aws_glue_job" "load_positions" {
  name              = "${var.name}-load-positions"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 60
  connections       = [aws_glue_connection.aurora.name]
  command {
    script_location = "${local.artifacts}/glue/load_positions.py"
    python_version  = "3"
  }
  default_arguments = merge(local.common_args, {
    "--job-bookmark-option" = "job-bookmark-disable"
    "--aurora_secret_arn"   = aws_rds_cluster.positions.master_user_secret[0].secret_arn
  })
}

resource "aws_glue_workflow" "nightly" {
  name = "${var.name}-nightly"
}

resource "aws_glue_trigger" "nightly_start" {
  name          = "${var.name}-nightly-start"
  type          = "SCHEDULED"
  schedule      = var.nightly_cron
  workflow_name = aws_glue_workflow.nightly.name
  actions {
    job_name = aws_glue_job.ingest_filings.name
  }
}

resource "aws_glue_trigger" "after_ingest" {
  name          = "${var.name}-after-ingest"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.nightly.name
  predicate {
    conditions {
      job_name = aws_glue_job.ingest_filings.name
      state    = "SUCCEEDED"
    }
  }
  actions {
    job_name = aws_glue_job.load_positions.name
  }
}
