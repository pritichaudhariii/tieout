"""Job 1: landed drops -> Great Expectations gate -> MERGE into quarter-partitioned Iceberg tables.

Each table keeps the SEC accession number on every row, plus the drop it was landed in, so any
number in PostgreSQL can be traced back to the filing (and the night) it came from.
"""

from __future__ import annotations

import json
import shutil
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from tieout.bookmarks import BookmarkStore
from tieout.config import CATALOG, DATABASE, Paths
from tieout.quality import Gate, QualityReport
from tieout.sec import drops

JOB = "ingest_filings"

DDL = {
    "submissions": """
        accession_number string, filing_date date, period_of_report date, date_of_orig_sub date,
        document_type string, issuer_cik string, issuer_name string, issuer_symbol string,
        filing_quarter string, landed_drop string""",
    "reporting_owners": """
        accession_number string, owner_cik string, owner_name string, relationship string,
        filing_quarter string, landed_drop string""",
    "nonderiv_transactions": """
        accession_number string, trans_sk bigint, security_title string, trans_date date,
        trans_code string, shares double, price double, acq_disp string, shares_after double,
        direct_indirect string, nature string, filing_date date, filing_quarter string,
        landed_drop string""",
}
RAW_TABLES = ("SUBMISSION", "REPORTINGOWNER", "NONDERIV_TRANS")
KEYS = {
    "submissions": ["accession_number"],
    "reporting_owners": ["accession_number", "owner_cik"],
    "nonderiv_transactions": ["accession_number", "trans_sk"],
}


def table(name: str) -> str:
    return f"{CATALOG}.{DATABASE}.{name}"


def create_tables(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{DATABASE}")
    for name, cols in DDL.items():
        spark.sql(
            f"""CREATE TABLE IF NOT EXISTS {table(name)} ({cols}) USING iceberg
                PARTITIONED BY (filing_quarter)
                TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read',
                               'write.update.mode'='merge-on-read',
                               'write.delete.mode'='merge-on-read')"""
        )


def sec_date(c: Column) -> Column:
    """SEC writes dates as ``31-JUL-2024``; Spark's parser wants ``31-Jul-2024``."""
    fixed = F.concat(F.substring(c, 1, 4), F.lower(F.substring(c, 5, 2)), F.substring(c, 7, 5))
    return F.to_date(fixed, "dd-MMM-yyyy")


def _num(c: str) -> Column:
    return F.col(c).cast("double")


def _blank_to_null(c: str) -> Column:
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def read_raw(spark: SparkSession, landing: Path, day: str) -> dict[str, DataFrame]:
    folder = landing / f"filing_date={day}"
    return {
        name: spark.read.option("sep", "\t")
        .option("header", True)
        .option("quote", "")
        .csv(str(folder / f"{name}.tsv"))
        for name in RAW_TABLES
    }


def drop_of(path_col: Column) -> Column:
    """``.../filing_date=2024-08-14/NONDERIV_TRANS.tsv`` -> ``2024-08-14`` (Glue reads)."""
    return F.regexp_extract(path_col, r"filing_date=(\d{4}-\d{2}-\d{2})", 1)


def normalize(raw: dict[str, DataFrame], day: str) -> dict[str, DataFrame]:
    """Typed, renamed frames for one drop. Shared by the local run and the Glue script."""
    quarter = F.concat(
        F.year("filing_date").cast("string"), F.lit("Q"), F.quarter("filing_date").cast("string")
    )
    sub = (
        raw["SUBMISSION"]
        .select(
            F.col("ACCESSION_NUMBER").alias("accession_number"),
            sec_date(F.col("FILING_DATE")).alias("filing_date"),
            sec_date(F.col("PERIOD_OF_REPORT")).alias("period_of_report"),
            sec_date(F.col("DATE_OF_ORIG_SUB")).alias("date_of_orig_sub"),
            F.col("DOCUMENT_TYPE").alias("document_type"),
            F.col("ISSUERCIK").alias("issuer_cik"),
            F.col("ISSUERNAME").alias("issuer_name"),
            F.col("ISSUERTRADINGSYMBOL").alias("issuer_symbol"),
        )
        .withColumn("filing_quarter", quarter)
        .withColumn("landed_drop", F.lit(day))
    )

    own = raw["REPORTINGOWNER"].select(
        F.col("ACCESSION_NUMBER").alias("accession_number"),
        F.col("RPTOWNERCIK").alias("owner_cik"),
        F.col("RPTOWNERNAME").alias("owner_name"),
        F.col("RPTOWNER_RELATIONSHIP").alias("relationship"),
    )
    tx = raw["NONDERIV_TRANS"].select(
        F.col("ACCESSION_NUMBER").alias("accession_number"),
        F.col("NONDERIV_TRANS_SK").cast("bigint").alias("trans_sk"),
        _blank_to_null("SECURITY_TITLE").alias("security_title"),
        sec_date(F.col("TRANS_DATE")).alias("trans_date"),
        _blank_to_null("TRANS_CODE").alias("trans_code"),
        _num("TRANS_SHARES").alias("shares"),
        _num("TRANS_PRICEPERSHARE").alias("price"),
        _blank_to_null("TRANS_ACQUIRED_DISP_CD").alias("acq_disp"),
        _num("SHRS_OWND_FOLWNG_TRANS").alias("shares_after"),
        _blank_to_null("DIRECT_INDIRECT_OWNERSHIP").alias("direct_indirect"),
        _blank_to_null("NATURE_OF_OWNERSHIP").alias("nature"),
    )
    sub_keys = sub.select("accession_number", "filing_date", "filing_quarter")
    tx = (
        tx.join(sub_keys.withColumn("has_submission", F.lit(True)), "accession_number", "left")
        .withColumn("has_submission", F.coalesce("has_submission", F.lit(False)))
        .withColumn("landed_drop", F.lit(day))
    )
    own = own.join(
        sub_keys.select("accession_number", "filing_quarter"), "accession_number", "left"
    ).withColumn("landed_drop", F.lit(day))
    return {"submissions": sub, "reporting_owners": own, "nonderiv_transactions": tx}


def read_drop(spark: SparkSession, landing: Path, day: str) -> dict[str, DataFrame]:
    return normalize(read_raw(spark, landing, day), day)


def merge(spark: SparkSession, name: str, batch: DataFrame) -> None:
    cols = [c.split()[0] for c in DDL[name].replace("\n", " ").split(",")]
    batch.select(*cols).createOrReplaceTempView(f"batch_{name}")
    on = " AND ".join(f"t.{k} = s.{k}" for k in KEYS[name])
    spark.sql(
        f"""MERGE INTO {table(name)} t USING batch_{name} s ON {on}
            WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"""
    )


@dataclass
class IngestResult:
    drops_loaded: list[str] = field(default_factory=list)
    drops_quarantined: dict[str, list[dict[str, object]]] = field(default_factory=dict)
    rows: dict[str, int] = field(default_factory=dict)
    seconds: float = 0.0


def quarantine(paths: Paths, day: str, report: QualityReport) -> None:
    target = paths.quarantine / f"filing_date={day}"
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(paths.landing / f"filing_date={day}", target)
    (target / "_validation.json").write_text(
        json.dumps({"drop": day, "failures": [asdict(f) for f in report.failures]}, indent=1) + "\n"
    )


def run(
    spark: SparkSession, paths: Paths, through: str | None = None, only: list[str] | None = None
) -> IngestResult:
    t0 = time.time()
    create_tables(spark)
    store = BookmarkStore(paths.bookmarks)
    available = drops(paths.landing)
    pending = only if only is not None else store.pending(JOB, available)
    if through:
        pending = [d for d in pending if d <= through]
    result = IngestResult()
    if not pending:
        return result
    batches = {day: read_drop(spark, paths.landing, day) for day in pending}
    result = gate_and_merge(spark, batches, lambda day, rep: quarantine(paths, day, rep))
    # Commit only after every MERGE succeeded (Glue: job.commit()).
    store.commit(JOB, result.drops_loaded, list(result.drops_quarantined))
    result.seconds = round(time.time() - t0, 1)
    return result


def gate_and_merge(
    spark: SparkSession,
    batches: dict[str, dict[str, DataFrame]],
    on_quarantine: Callable[[str, QualityReport], None],
) -> IngestResult:
    """Check each drop on its own; MERGE the ones that pass in one go. Shared with Glue."""
    result = IngestResult()
    gate = Gate()
    good: dict[str, list[DataFrame]] = {k: [] for k in DDL}
    for day, frames in sorted(batches.items()):
        report = gate.check(frames)
        if report.success:
            result.drops_loaded.append(day)
            for k in DDL:
                good[k].append(frames[k])
        else:
            on_quarantine(day, report)
            result.drops_quarantined[day] = [asdict(f) for f in report.failures]
    for name, parts in good.items():
        if not parts:
            continue
        batch = parts[0]
        for p in parts[1:]:
            batch = batch.unionByName(p)
        batch = batch.cache()
        result.rows[name] = batch.count()
        merge(spark, name, batch)
        batch.unpersist()
    return result
