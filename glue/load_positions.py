"""AWS Glue entry point for job 2: Iceberg (Glue catalog) -> reconciliation -> Aurora PostgreSQL.

Defined in infra/terraform/glue.tf; NOT run by this repository (see ingest_filings.py). The Aurora
connection string comes from the Secrets Manager secret that Terraform creates with the cluster.
"""

import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

from tieout.jobs import load_positions

args = getResolvedOptions(sys.argv, ["JOB_NAME", "aurora_secret_arn"])
glue = GlueContext(SparkContext.getOrCreate())
job = Job(glue)
job.init(args["JOB_NAME"], args)

secret = json.loads(
    boto3.client("secretsmanager").get_secret_value(SecretId=args["aurora_secret_arn"])[
        "SecretString"
    ]
)
dsn = (
    f"postgresql://{secret['username']}:{secret['password']}@{secret['host']}:"
    f"{secret.get('port', 5432)}/{secret.get('dbname', 'tieout')}?sslmode=require"
)
result = load_positions.run(glue.spark_session, dsn)
print(json.dumps({"rows": result.rows, "stats": [vars(s) for s in result.stats]}))
job.commit()
