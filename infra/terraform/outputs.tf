output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "athena_workgroup" {
  value = aws_athena_workgroup.insider.name
}

output "aurora_endpoint" {
  value = aws_rds_cluster.positions.endpoint
}

output "nightly_workflow" {
  value = aws_glue_workflow.nightly.name
}
