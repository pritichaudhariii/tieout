from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from tieout import sec
from tieout.bookmarks import BookmarkStore
from tieout.config import Paths
from tieout.jobs import ingest_filings

from .conftest import Filing, Tx, write_drop

D1, D2 = date(2024, 3, 1), date(2024, 3, 4)


def _drop(lake: Paths, day: date, n: int = 3) -> str:
    return write_drop(
        lake.landing,
        [
            Filing(
                f"0000000001-24-{day.day:02d}{i:04d}",
                day,
                "0000000100",
                [f"{i}"],
                [Tx("P", 100, 1100), Tx("S", 50, 1050)],
            )
            for i in range(n)
        ],
    )


def _count(spark: SparkSession, t: str) -> int:
    return spark.table(f"glue_catalog.insider.{t}").count()


def test_clean_drops_merge_and_bookmark(spark: SparkSession, lake: Paths) -> None:
    _drop(lake, D1)
    _drop(lake, D2)
    res = ingest_filings.run(spark, lake)
    assert res.drops_loaded == ["2024-03-01", "2024-03-04"] and not res.drops_quarantined
    assert _count(spark, "nonderiv_transactions") == 12
    assert ingest_filings.run(spark, lake).drops_loaded == []  # bookmark: nothing new
    row = spark.sql(
        "SELECT DISTINCT filing_quarter, landed_drop FROM "
        "glue_catalog.insider.submissions WHERE landed_drop = '2024-03-04'"
    ).first()
    assert row is not None and row["filing_quarter"] == "2024Q1"


def test_rerun_of_same_drop_is_idempotent(spark: SparkSession, lake: Paths) -> None:
    _drop(lake, D1)
    ingest_filings.run(spark, lake)
    BookmarkStore(lake.bookmarks).release(ingest_filings.JOB, "2024-03-01")
    ingest_filings.run(spark, lake)  # MERGE on (accession, sk): no duplicates
    assert _count(spark, "nonderiv_transactions") == 6
    assert _count(spark, "submissions") == 3


@pytest.mark.parametrize(
    ("fault", "expectation"),
    [
        ("shifted_columns", "expect_column_values_to_be_in_set"),
        ("duplicated", "expect_compound_columns_to_be_unique"),
        ("truncated", "expect_column_values_to_be_in_set"),
    ],
)
def test_bad_drop_is_quarantined_and_not_merged(
    spark: SparkSession, lake: Paths, fault: str, expectation: str
) -> None:
    good = _drop(lake, D1)
    bad = _drop(lake, D2, n=4)
    sec.inject_fault(lake.landing, bad, fault)
    res = ingest_filings.run(spark, lake)
    assert res.drops_loaded == [good]
    assert expectation in {f["expectation"] for f in res.drops_quarantined[bad]}
    assert _count(spark, "nonderiv_transactions") == 6  # only the good drop
    assert (lake.quarantine / f"filing_date={bad}" / "_validation.json").exists()
    st = BookmarkStore(lake.bookmarks).state(ingest_filings.JOB)
    assert st.quarantined == [bad] and bad in st.processed  # not retried every night


def test_fixed_drop_can_be_replayed(spark: SparkSession, lake: Paths, tmp_path: Path) -> None:
    bad = _drop(lake, D2)
    sec.inject_fault(lake.landing, bad, "duplicated")
    assert ingest_filings.run(spark, lake).drops_quarantined
    _drop(lake, D2)  # the feed re-delivers the day correctly
    BookmarkStore(lake.bookmarks).release(ingest_filings.JOB, bad)
    again = ingest_filings.run(spark, lake)
    assert again.drops_loaded == [bad], again
    assert _count(spark, "nonderiv_transactions") == 6
