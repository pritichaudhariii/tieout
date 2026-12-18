"""End to end into PostgreSQL. Needs a database: TIEOUT_PG_TEST=postgresql://... (CI sets it)."""

import os
from datetime import date

import psycopg
import pytest
from pyspark.sql import SparkSession

from tieout.config import Paths
from tieout.jobs import ingest_filings, load_positions

from .conftest import Filing, Tx, write_drop

DSN = os.environ.get("TIEOUT_PG_TEST")
pytestmark = pytest.mark.skipif(not DSN, reason="TIEOUT_PG_TEST not set")


def test_nightly_loads_position_tables_with_lineage(spark: SparkSession, lake: Paths) -> None:
    assert DSN
    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute(
            "DROP TABLE IF EXISTS positions, position_breaks, split_events, amendments,"
            " recon_runs, quarantine_log"
        )
    iss = "0000000100"
    write_drop(
        lake.landing,
        [Filing("0000000009-24-000001", date(2024, 1, 5), iss, ["1"], [Tx("P", 100, 1100)])],
    )
    write_drop(
        lake.landing,
        [Filing("0000000009-24-000002", date(2024, 2, 5), iss, ["1"], [Tx("S", 100, 900)])],
    )  # 100 shares unaccounted for
    ingest_filings.run(spark, lake)
    out = load_positions.run(spark, DSN, through="2024-02-05")
    assert out.rows["positions"] == 1 and out.rows["position_breaks"] == 1
    with psycopg.connect(DSN) as c:
        row = c.execute(
            "SELECT accession_number, prev_accession_number, expected, reported, gap,"
            " status FROM position_breaks"
        ).fetchone()
        assert row == (
            "0000000009-24-000002",
            "0000000009-24-000001",
            1000.0,
            900.0,
            -100.0,
            "open",
        )
        assert c.execute("SELECT open_breaks, last_accession FROM positions").fetchone() == (
            1,
            "0000000009-24-000002",
        )
        runs = c.execute("SELECT mode, positions, broken FROM recon_runs ORDER BY mode").fetchall()
        assert runs == [("amendments", 1, 1), ("naive", 1, 1), ("splits", 1, 1)]
    load_positions.run(spark, DSN)  # a second run replaces, never duplicates
    with psycopg.connect(DSN) as c:
        assert c.execute("SELECT count(*) FROM position_breaks").fetchone() == (1,)
