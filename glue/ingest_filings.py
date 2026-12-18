"""AWS Glue entry point for job 1 (Glue 5.0: Spark 3.5, Python 3.11).

Defined in infra/terraform/glue.tf. NOT run by this repository's CI or by the local replay: the
local run calls the same ``normalize`` and ``gate_and_merge`` functions with a JSON bookmark store
in place of Glue's. Job bookmarks work here because every read is a DynamicFrame read with a
``transformation_ctx``; ``job.commit()`` moves them only after every MERGE has succeeded.
"""

import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

from tieout.jobs.ingest_filings import RAW_TABLES, create_tables, drop_of, gate_and_merge, normalize

args = getResolvedOptions(sys.argv, ["JOB_NAME", "landing_path", "quarantine_bucket"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)
create_tables(spark)

raw = {}
for name in RAW_TABLES:
    others = [f"**/{t}.tsv" for t in RAW_TABLES if t != name]
    dyf = glue.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [args["landing_path"]],
            "recurse": True,
            "exclusions": json.dumps(others),
        },
        format="csv",
        format_options={"separator": "\t", "withHeader": True, "quoteChar": -1},
        transformation_ctx=f"landing_{name.lower()}",
    )
    raw[name] = dyf.toDF().withColumn("_drop", drop_of(F.input_file_name()))

days = sorted(r["_drop"] for r in raw["SUBMISSION"].select("_drop").distinct().collect())
batches = {
    d: normalize({k: v.where(F.col("_drop") == d).drop("_drop") for k, v in raw.items()}, d)
    for d in days
}
s3 = boto3.client("s3")


def quarantine(day, report):
    body = json.dumps({"drop": day, "failures": [vars(f) for f in report.failures]})
    s3.put_object(
        Bucket=args["quarantine_bucket"],
        Key=f"filing_date={day}/_validation.json",
        Body=body.encode(),
    )


result = gate_and_merge(spark, batches, quarantine)
print(
    json.dumps(
        {
            "loaded": result.drops_loaded,
            "quarantined": list(result.drops_quarantined),
            "rows": result.rows,
        }
    )
)
job.commit()
