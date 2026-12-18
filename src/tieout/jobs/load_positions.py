"""Job 2: Iceberg -> reconciliation -> PostgreSQL position tables.

The position tables are replaced in one transaction (readers see the old tables until COMMIT), and
each run appends its break rates to ``recon_runs`` so the trend is kept.
"""

from __future__ import annotations

import io
import json
import time
from dataclasses import dataclass, field
from datetime import date
from importlib import resources
from typing import Any

import psycopg
from pyspark.sql import DataFrame, SparkSession

from tieout.recon import ModeStats, reconcile

TABLES = ("positions", "position_breaks", "split_events", "amendments")


def schema_sql() -> str:
    return resources.files("tieout").joinpath("schema.sql").read_text()


def ensure_schema(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute(schema_sql())


def _copy(cur: psycopg.Cursor[Any], name: str, df: DataFrame) -> int:
    pdf: Any = df.toPandas()
    buf = io.StringIO()
    pdf.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cols = ", ".join(pdf.columns)
    with cur.copy(f"COPY {name} ({cols}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as cp:
        cp.write(buf.read())
    return len(pdf)


@dataclass
class LoadResult:
    stats: list[ModeStats] = field(default_factory=list)
    rows: dict[str, int] = field(default_factory=dict)
    seconds: float = 0.0


def run(
    spark: SparkSession,
    dsn: str,
    through: str | None = None,
    quarantined: dict[str, Any] | None = None,
) -> LoadResult:
    t0 = time.time()
    rec = reconcile(spark)
    out = LoadResult(stats=rec.stats)
    ensure_schema(dsn)
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for name in TABLES:
            cur.execute(f"TRUNCATE {name}")
        out.rows["positions"] = _copy(cur, "positions", rec.positions)
        out.rows["position_breaks"] = _copy(cur, "position_breaks", rec.breaks)
        out.rows["split_events"] = _copy(cur, "split_events", rec.splits)
        out.rows["amendments"] = _copy(cur, "amendments", rec.amendments)
        for s in rec.stats:
            cur.execute(
                "INSERT INTO recon_runs (through, mode, positions, broken, broken_pct)"
                " VALUES (%s, %s, %s, %s, %s)",
                (
                    date.fromisoformat(through) if through else None,
                    s.mode,
                    s.positions,
                    s.broken,
                    s.pct,
                ),
            )
        for day, failures in (quarantined or {}).items():
            cur.execute(
                "INSERT INTO quarantine_log (drop_date, failures) VALUES (%s, %s)",
                (date.fromisoformat(day), json.dumps(failures)),
            )
        conn.commit()
    spark.catalog.clearCache()  # the reconciliation caches its views; release them every run
    out.seconds = round(time.time() - t0, 1)
    return out
