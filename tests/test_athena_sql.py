"""The Athena queries are plain ANSI SQL over the Glue catalog; check they run locally."""

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from tieout.config import Paths
from tieout.jobs import ingest_filings

from .conftest import Filing, Tx, write_drop

QUERIES = sorted((Path(__file__).parents[1] / "sql" / "athena").glob("*.sql"))


@pytest.mark.parametrize("path", QUERIES, ids=[p.stem for p in QUERIES])
def test_athena_query_runs(spark: SparkSession, lake: Paths, path: Path) -> None:
    write_drop(
        lake.landing,
        [
            Filing(
                "0000000009-24-000001",
                date(2024, 1, 5),
                "0000000100",
                ["1"],
                [Tx("P", 100, 1100), Tx("S", 10, 1090)],
            )
        ],
    )
    ingest_filings.run(spark, lake)
    spark.sql("USE glue_catalog.insider")
    spark.sql(path.read_text().strip().rstrip(";")).collect()
