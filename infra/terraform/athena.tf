resource "aws_athena_workgroup" "insider" {
  name = "${var.name}-insider"
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 10737418240 # 10 GiB
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.artifacts.bucket}/athena-results/"
    }
  }
}

resource "aws_athena_named_query" "queries" {
  for_each  = fileset("${path.module}/../../sql/athena", "*.sql")
  name      = trimsuffix(each.value, ".sql")
  workgroup = aws_athena_workgroup.insider.id
  database  = aws_glue_catalog_database.insider.name
  query     = file("${path.module}/../../sql/athena/${each.value}")
}
