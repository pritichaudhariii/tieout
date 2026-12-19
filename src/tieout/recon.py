"""Reconcile insider positions against the holdings the insiders themselves report.

Every Form 4 transaction row carries ``shares_after``: what the insider says they hold after it.
A *position* is one insider's holding of one security of one issuer, held one way
(issuer, owner, security title, direct/indirect, nature of ownership). For each filing that
touches a position:

    expected = closing holding reported on the previous filing + net shares of this filing
    break    = |reported closing - expected| > max(1 share, 0.05%)

Three rule sets are run side by side so each fix can be measured on its own:

* ``naive``       every Form 4 and 4/A counted as filed;
* ``amendments``  a 4/A supersedes, for the positions it reports, the Form 4 it amends
                  (same issuer and owner, ``DATE_OF_ORIG_SUB`` = the original's filing date);
                  counting both double-counts the transactions;
* ``splits``      as ``amendments``, plus stock splits inferred from the filings themselves:
                  a break whose holdings jumped by a clean ratio (2:1, 3:2, 1:10 ...) and that at
                  least two different insiders of the same issuer show around the same dates.
                  Insiders do not file a Form 4 for a split, so nothing else records it.

Only filings with a single reporting owner are used (a joint filing reports one shared row for
several insiders and cannot be split between them).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession

from tieout.config import CATALOG, DATABASE

POS = "issuer, owner, title, di, nature"
POS_COLS = POS.split(", ")


def _same_pos(a: str, b: str) -> str:
    return " AND ".join(f"{a}.{c} = {b}.{c}" for c in POS_COLS)


TOL = "greatest(1.0, 0.0005 * abs({x}))"


def _t(name: str) -> str:
    return f"{CATALOG}.{DATABASE}.{name}"


TX_SQL = f"""
WITH one_owner AS (
  SELECT accession_number, max(owner_cik) AS owner
  FROM {_t("reporting_owners")} GROUP BY accession_number HAVING count(*) = 1
)
SELECT t.accession_number AS acc, s.document_type AS form, s.filing_date AS fdate,
       s.date_of_orig_sub AS orig, s.issuer_cik AS issuer, o.owner,
       trim(regexp_replace(upper(t.security_title), '[^A-Z0-9]+', ' ')) AS title,
       t.direct_indirect AS di,
       coalesce(trim(regexp_replace(upper(t.nature), '[^A-Z0-9]+', ' ')), '') AS nature,
       t.trans_date AS tdate, t.trans_sk AS sk,
       t.shares * CASE WHEN t.acq_disp = 'D' THEN -1 ELSE 1 END AS signed,
       t.shares_after AS after
FROM {_t("nonderiv_transactions")} t
JOIN {_t("submissions")} s ON s.accession_number = t.accession_number
JOIN one_owner o ON o.accession_number = t.accession_number
WHERE s.document_type IN ('4', '4/A') AND t.shares_after IS NOT NULL AND t.shares IS NOT NULL
"""

# One row per (position, filing): net change and the closing holding (last row in filing order).
FILINGS_SQL = f"""
SELECT {POS}, acc, max(form) AS form, max(fdate) AS fdate, max(orig) AS orig,
       max(tdate) AS tdate, sum(signed) AS net, max_by(after, sk) AS closing
FROM tx GROUP BY {POS}, acc
"""

SUPERSEDED_SQL = f"""
SELECT DISTINCT o.acc AS original_acc, a.acc AS amendment_acc,
       {", ".join("o." + c for c in POS_COLS)}
FROM filings a JOIN filings o
  ON a.form = '4/A' AND o.form = '4' AND o.fdate = a.orig AND {_same_pos("o", "a")}
"""

CHAIN_SQL = f"""
WITH c AS (
  SELECT *, lag(closing) OVER w AS prev, lag(acc) OVER w AS prev_acc,
         lag(fdate) OVER w AS prev_fdate, row_number() OVER w AS rn,
         count(*) OVER (PARTITION BY {POS}) AS n
  FROM {{src}}
  WINDOW w AS (PARTITION BY {POS} ORDER BY fdate, tdate, acc)
)
SELECT *, closing - (prev + net) AS gap,
       rn > 1 AND abs(closing - (prev + net)) > {TOL.format(x="closing")} AS brk
FROM c
"""

# Ratio implied by a break: holdings before this filing's own transactions / previous closing.
SPLIT_CANDIDATES_SQL = """
SELECT *, (closing - net) / prev AS ratio FROM chain_amendments
WHERE brk AND prev >= 100 AND closing - net > 0
"""

SPLIT_K_SQL = """
SELECT *, CASE
  WHEN abs(ratio - 1.5) <= 0.003 THEN 1.5
  WHEN ratio >= 1.9 AND abs(ratio - round(ratio)) <= 0.002 * ratio THEN round(ratio)
  WHEN ratio <= 0.55 AND abs(1 / ratio - round(1 / ratio)) <= 0.01 / ratio
       THEN 1.0 / round(1 / ratio)
  END AS factor
FROM split_candidates
"""

SPLIT_EVENTS_SQL = """
SELECT issuer, factor, count(DISTINCT owner) AS owners,
       min(prev_fdate) AS first_prev, max(prev_fdate) AS last_prev,
       min(fdate) AS first_after, max(fdate) AS last_after
FROM split_k WHERE factor IS NOT NULL GROUP BY issuer, factor HAVING count(DISTINCT owner) >= 2
"""

# A break is explained by a split if the issuer has an event with the same factor and this
# position's (previous filing, this filing] interval overlaps the event's span (from the earliest
# "before" filing to the latest "after" filing of the insiders that corroborate it).
SPLIT_EXPLAINED_SQL = """
SELECT DISTINCT c.issuer, c.owner, c.title, c.di, c.nature, c.acc, e.factor
FROM split_k c JOIN split_events e
  ON c.issuer = e.issuer AND c.factor = e.factor
 AND c.prev_fdate <= e.last_after AND c.fdate >= e.first_prev
"""

CHAIN_SPLITS_SQL = """
SELECT c.*, x.factor AS split_factor,
       CASE WHEN x.factor IS NOT NULL THEN false ELSE c.brk END AS open_break
FROM chain_amendments c LEFT JOIN split_explained x
  ON c.issuer = x.issuer AND c.owner = x.owner AND c.title = x.title AND c.di = x.di
 AND c.nature = x.nature AND c.acc = x.acc
"""


@dataclass
class ModeStats:
    mode: str
    positions: int
    broken: int

    @property
    def pct(self) -> float:
        return round(100.0 * self.broken / self.positions, 2) if self.positions else 0.0


def _stats(spark: SparkSession, view: str, mode: str, flag: str) -> ModeStats:
    row = spark.sql(
        f"""SELECT count(*) AS positions, coalesce(sum(CAST(b AS INT)), 0) AS broken FROM (
              SELECT bool_or({flag}) AS b FROM {view} GROUP BY {POS} HAVING count(*) >= 2)"""
    ).first()
    assert row is not None
    return ModeStats(mode, int(row["positions"]), int(row["broken"]))


@dataclass
class Reconciliation:
    stats: list[ModeStats]
    positions: DataFrame
    breaks: DataFrame
    splits: DataFrame
    amendments: DataFrame


def reconcile(spark: SparkSession) -> Reconciliation:
    spark.sql(TX_SQL).createOrReplaceTempView("tx")
    spark.sql(FILINGS_SQL).cache().createOrReplaceTempView("filings")
    spark.sql(SUPERSEDED_SQL).cache().createOrReplaceTempView("superseded")
    spark.sql(
        f"""SELECT f.* FROM filings f LEFT ANTI JOIN superseded s
            ON f.acc = s.original_acc AND {_same_pos("f", "s")}"""
    ).createOrReplaceTempView("filings_amended")

    spark.sql(CHAIN_SQL.format(src="filings")).createOrReplaceTempView("chain_naive")
    spark.sql(CHAIN_SQL.format(src="filings_amended")).cache().createOrReplaceTempView(
        "chain_amendments"
    )
    spark.sql(SPLIT_CANDIDATES_SQL).createOrReplaceTempView("split_candidates")
    spark.sql(SPLIT_K_SQL).cache().createOrReplaceTempView("split_k")
    spark.sql(SPLIT_EVENTS_SQL).cache().createOrReplaceTempView("split_events")
    spark.sql(SPLIT_EXPLAINED_SQL).createOrReplaceTempView("split_explained")
    spark.sql(CHAIN_SPLITS_SQL).cache().createOrReplaceTempView("chain_final")

    stats = [
        _stats(spark, "chain_naive", "naive", "brk"),
        _stats(spark, "chain_amendments", "amendments", "brk"),
        _stats(spark, "chain_final", "splits", "open_break"),
    ]
    positions = spark.sql(
        f"""SELECT issuer AS issuer_cik, owner AS owner_cik, title AS security_title,
                   di AS direct_indirect, nature,
                   count(*) AS filings,
                   max_by(closing, struct(fdate, tdate, acc)) AS shares_reported,
                   max_by(prev + net, struct(fdate, tdate, acc)) AS shares_expected,
                   max_by(acc, struct(fdate, tdate, acc)) AS last_accession,
                   max(fdate) AS last_filing_date,
                   sum(CAST(open_break AS INT)) AS open_breaks,
                   coalesce(exp(sum(ln(split_factor))), 1.0) AS split_factor
            FROM chain_final GROUP BY {POS}"""
    )
    breaks = spark.sql(
        """SELECT issuer AS issuer_cik, owner AS owner_cik, title AS security_title,
                   di AS direct_indirect, nature, acc AS accession_number,
                   prev_acc AS prev_accession_number, fdate AS filing_date,
                   prev_fdate AS prev_filing_date, prev AS prev_reported, net,
                   prev + net AS expected, closing AS reported, gap,
                   CASE WHEN split_factor IS NOT NULL THEN 'split' ELSE 'open' END AS status,
                   split_factor
            FROM chain_final WHERE brk"""
    )
    splits = spark.sql(
        "SELECT issuer AS issuer_cik, factor, owners, first_after, last_after FROM split_events"
    )
    amendments = spark.sql(
        "SELECT DISTINCT original_acc AS original_accession, amendment_acc AS amendment_accession"
        " FROM superseded"
    )
    return Reconciliation(stats, positions, breaks, splits, amendments)


_CHAINS = (
    ("naive", "chain_naive", "brk"),
    ("amendments", "chain_amendments", "brk"),
    ("splits", "chain_final", "open_break"),
)


def per_filing(spark: SparkSession) -> list[dict[str, object]]:
    """Breaks per filing-to-filing comparison, not per position, under three thresholds:
    the exact rule (max(1 share, 0.05%)), a 1% tolerance, and a 1% tolerance on comparisons whose
    two filings are at most 90 days apart. Run after ``reconcile``."""
    out: list[dict[str, object]] = []
    for mode, view, flag in _CHAINS:
        not_split = "split_factor IS NULL" if view == "chain_final" else "true"
        loose = f"abs(gap) > greatest(1.0, 0.01 * abs(closing)) AND {not_split}"
        for measure, cond, where in (
            ("exact", flag, "rn > 1"),
            ("tolerance_1pct", loose, "rn > 1"),
            ("tolerance_1pct_gap_le_90d", loose, "rn > 1 AND datediff(fdate, prev_fdate) <= 90"),
        ):
            r = spark.sql(
                f"SELECT count(*) AS n, coalesce(sum(CAST({cond} AS INT)), 0) AS k"
                f" FROM {view} WHERE {where}"
            ).first()
            assert r is not None
            n, k = int(r["n"]), int(r["k"])
            out.append(
                {
                    "mode": mode,
                    "measure": measure,
                    "comparisons": n,
                    "broken": k,
                    "pct": round(100.0 * k / n, 2) if n else 0.0,
                }
            )
    return out


def touched_subsets(spark: SparkSession) -> list[dict[str, object]]:
    """Share of broken positions among only the positions a superseded amendment or an
    inferred split touched, before (naive) and after both fixes. Run after ``reconcile``."""
    spark.sql(
        f"SELECT DISTINCT {POS} FROM chain_naive"
        " WHERE acc IN (SELECT amendment_acc FROM superseded)"
    ).createOrReplaceTempView("touched_amendment")
    spark.sql(f"SELECT DISTINCT {POS} FROM split_explained").createOrReplaceTempView(
        "touched_split"
    )
    spark.sql(
        "SELECT * FROM touched_amendment UNION SELECT * FROM touched_split"
    ).createOrReplaceTempView("touched_either")
    out: list[dict[str, object]] = []
    for subset in ("touched_either", "touched_amendment", "touched_split"):
        row: dict[str, object] = {"subset": subset.removeprefix("touched_")}
        for when, view, flag in (
            ("before", "chain_naive", "brk"),
            ("after", "chain_final", "open_break"),
        ):
            r = spark.sql(
                f"""SELECT count(*) AS n, coalesce(sum(CAST(b AS INT)), 0) AS k FROM (
                      SELECT bool_or({flag}) AS b FROM {view} c LEFT SEMI JOIN {subset} t
                        ON {_same_pos("c", "t")}
                      GROUP BY {POS} HAVING count(*) >= 2)"""
            ).first()
            assert r is not None
            n, k = int(r["n"]), int(r["k"])
            row[f"{when}_positions"], row[f"{when}_broken"] = n, k
            row[f"{when}_pct"] = round(100.0 * k / n, 2) if n else 0.0
        out.append(row)
    return out
