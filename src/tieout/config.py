"""Paths and the Spark session.

The same job code runs in two places:

* locally: Spark in local mode, an Iceberg *Hadoop* catalog on the local disk, a JSON bookmark
  file and PostgreSQL in Docker;
* on AWS Glue 4.0+: the Iceberg *Glue* catalog on S3, Glue job bookmarks and Aurora PostgreSQL
  (see ``infra/terraform``).

Both expose the Iceberg catalog under the name ``glue_catalog`` so every SQL statement is the same.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

CATALOG = "glue_catalog"
DATABASE = "insider"
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1"


@dataclass(frozen=True)
class Paths:
    root: Path

    @property
    def sec(self) -> Path:  # downloaded quarterly zips from SEC
        return self.root / "sec"

    @property
    def landing(self) -> Path:  # one folder per filing day (what a nightly pull would land)
        return self.root / "landing"

    @property
    def warehouse(self) -> Path:  # Iceberg warehouse (s3://<bucket>/warehouse on AWS)
        return self.root / "warehouse"

    @property
    def quarantine(self) -> Path:
        return self.root / "quarantine"

    @property
    def bookmarks(self) -> Path:
        return self.root / "bookmarks.json"


def paths() -> Paths:
    return Paths(Path(os.environ.get("TIEOUT_DATA", "data")).resolve())


def pg_dsn() -> str:
    return os.environ.get("TIEOUT_PG", "postgresql://tieout:tieout@localhost:54331/tieout")


def spark_session(warehouse: Path, app: str = "tieout") -> SparkSession:
    """Local Spark with an Iceberg Hadoop catalog named like the Glue catalog."""
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("TIEOUT_SPARK_MASTER", "local[2]"))
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(warehouse))
        .config("spark.sql.shuffle.partitions", os.environ.get("TIEOUT_SHUFFLE", "8"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.defaultCatalog", CATALOG)
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.driver.memory", os.environ.get("TIEOUT_DRIVER_MEMORY", "2g"))
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
