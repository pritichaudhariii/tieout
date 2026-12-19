"""Build results/summary.json and docs/results.svg from a finished replay.

Reads the replay log (one JSON line per job run), the Iceberg tables and the PostgreSQL position
tables, so every number in the README comes from this file.
"""

from __future__ import annotations

import json
import statistics
from pathlib import Path
from typing import Any

import psycopg
from pyspark.sql import SparkSession

from tieout.recon import per_filing, reconcile, touched_subsets


def _q(conn: psycopg.Connection[Any], sql: str) -> list[tuple[Any, ...]]:
    return list(conn.execute(sql).fetchall())


def build(spark: SparkSession, dsn: str, log: Path, faults: Path) -> dict[str, Any]:
    runs = [json.loads(line) for line in log.read_text().splitlines() if line.strip()]
    spark.sql("USE glue_catalog.insider")
    data = spark.sql(
        """SELECT count(*) AS filings,
                  sum(CASE WHEN document_type = '4' THEN 1 ELSE 0 END) AS form4,
                  sum(CASE WHEN document_type = '4/A' THEN 1 ELSE 0 END) AS form4a,
                  min(filing_date) AS first, max(filing_date) AS last,
                  count(DISTINCT filing_quarter) AS quarters,
                  count(DISTINCT landed_drop) AS drops
           FROM submissions"""
    ).first()
    assert data is not None
    tx_rows = spark.table("nonderiv_transactions").count()
    names = {
        r["issuer_cik"]: (r["issuer_name"], r["issuer_symbol"])
        for r in spark.sql(
            "SELECT issuer_cik, max(issuer_name) AS issuer_name,"
            " max(issuer_symbol) AS issuer_symbol FROM submissions GROUP BY issuer_cik"
        ).collect()
    }
    quarantined: dict[str, Any] = {}
    for r in runs:
        quarantined.update(r["ingest"]["drops_quarantined"])
    final = next(r for r in reversed(runs) if "load" in r)
    modes = {s["mode"]: s for s in final["load"]["stats"]}
    with psycopg.connect(dsn) as conn:
        status = dict(_q(conn, "SELECT status, count(*) FROM position_breaks GROUP BY status"))
        gap_sign = dict(
            _q(
                conn,
                "SELECT CASE WHEN gap > 0 THEN 'more_than_expected' ELSE 'less_than_expected' END,"
                " count(*) FROM position_breaks WHERE status = 'open' GROUP BY 1",
            )
        )
        splits = _q(
            conn,
            "SELECT issuer_cik, factor, owners, first_after, last_after FROM split_events"
            " ORDER BY owners DESC, issuer_cik",
        )
        amendments = _q(conn, "SELECT count(*) FROM amendments")[0][0]
        positions = _q(conn, "SELECT count(*), sum(open_breaks) FROM positions")[0]
        profile = _q(
            conn,
            """SELECT count(*),
                 sum((abs(gap) <= 0.01 * greatest(abs(reported), 1))::int),
                 sum((filing_date - prev_filing_date > 90)::int),
                 sum((abs(reported - prev_reported) <= greatest(1, 0.0005 * abs(reported))
                      AND net <> 0)::int),
                 sum((abs(reported - (prev_reported - net)) <= greatest(1, 0.0005 * abs(reported))
                      AND net <> 0)::int)
               FROM position_breaks WHERE status = 'open'""",
        )[0]
    ingest_s = [r["ingest"]["seconds"] for r in runs]
    load_s = [r["load"]["seconds"] for r in runs if "load" in r]
    reconcile(spark)  # temp views for the two extra measures (same rules as the last load)
    filing_measures = per_filing(spark)
    subsets = touched_subsets(spark)
    summary = {
        "data": {
            "source": "SEC Insider Transactions Data Sets (Forms 3/4/5)",
            "first_filing": str(data["first"]),
            "last_filing": str(data["last"]),
            "quarters": data["quarters"],
            "drops_loaded": data["drops"],
            "filings": data["filings"],
            "form4": data["form4"],
            "form4a": data["form4a"],
            "nonderivative_rows": tx_rows,
        },
        "job_runs": {
            "runs": len(runs),
            "filing_days_per_run": 5,
            "ingest_seconds_median": statistics.median(ingest_s),
            "load_seconds_median": statistics.median(load_s),
            "quarantined": quarantined,
            "replayed_from_quarantine": [
                d for r in runs for d in r.get("replayed_from_quarantine", [])
            ],
            "before_quarantine_replay": next(
                {s["mode"]: s["pct"] for s in r["load"]["stats"]}
                for r in reversed(runs)
                if "load" in r and "replayed_from_quarantine" not in r
            ),
            "injected_faults": json.loads(faults.read_text()) if faults.exists() else {},
        },
        "reconciliation": {
            "modes": modes,
            "positions_fixed_by_amendments": modes["naive"]["broken"]
            - modes["amendments"]["broken"],
            "positions_fixed_by_splits": modes["amendments"]["broken"] - modes["splits"]["broken"],
            "amendment_pairs_superseded": amendments,
            "split_events": len(splits),
            "breaks_by_status": status,
            "open_breaks_by_direction": gap_sign,
            "positions_loaded": positions[0],
            "open_break_profile": {
                "open_breaks": profile[0],
                "within_1pct_of_holding": profile[1],
                "more_than_90_days_since_previous_filing": profile[2],
                "holding_not_updated": profile[3],
                "sign_flipped": profile[4],
            },
        },
        "per_filing": filing_measures,
        "touched_subsets": subsets,
        "split_events": [
            {
                "issuer_cik": s[0],
                "issuer": names.get(s[0], ("?", None))[0],
                "symbol": names.get(s[0], ("?", None))[1],
                "ratio": f"{int(s[1])}:1"
                if s[1] >= 1 and s[1] == int(s[1])
                else ("3:2" if s[1] == 1.5 else f"1:{round(1 / s[1])}"),
                "insiders": s[2],
                "seen_from": str(s[3]),
                "seen_to": str(s[4]),
            }
            for s in splits
        ],
        "trend": [
            {"through": r["through"], **{s["mode"]: s["pct"] for s in r["load"]["stats"]}}
            for r in runs
            if "load" in r
        ],
    }
    return summary


FONT = "-apple-system, Segoe UI, Helvetica, Arial, sans-serif"


def svg(summary: dict[str, Any]) -> str:
    """Horizontal bars: share of positions with at least one break, per rule set."""
    modes = summary["reconciliation"]["modes"]
    labels = [
        ("naive", "Every Form 4 and 4/A counted as filed"),
        ("amendments", "4/A supersedes the Form 4 it amends"),
        ("splits", "…and inferred stock splits applied"),
    ]
    w, bar_h, gap, left, top = 760, 34, 18, 300, 46
    scale = (w - left - 210) / max(m["pct"] for m in modes.values())
    h = top + len(labels) * (bar_h + gap) + 30
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" font-family="{FONT}">',
        f'<rect width="{w}" height="{h}" fill="#ffffff"/>',
        '<text x="16" y="26" font-size="15" font-weight="600" fill="#1f2328">'
        "Insider positions with at least one holdings break (Jan 2024 - Mar 2025)</text>",
    ]
    for i, (mode, label) in enumerate(labels):
        m = modes[mode]
        y = top + i * (bar_h + gap)
        bw = m["pct"] * scale
        color = "#9aa4b2" if mode != "splits" else "#2f6fde"
        out += [
            f'<text x="16" y="{y + bar_h / 2 + 5}" font-size="13" fill="#1f2328">{label}</text>',
            f'<rect x="{left}" y="{y}" width="{bw:.1f}" height="{bar_h}" rx="3" fill="{color}"/>',
            f'<text x="{left + bw + 8:.1f}" y="{y + bar_h / 2 + 5}" font-size="13" '
            f'fill="#1f2328">{m["pct"]:.2f}%  ({m["broken"]:,} of {m["positions"]:,})</text>',
        ]
    out.append(
        f'<text x="16" y="{h - 10}" font-size="11" fill="#57606a">Positions with two or more '
        "single-owner Form 4 filings. Source: SEC Insider Transactions Data Sets.</text>"
    )
    out.append("</svg>")
    return "\n".join(out) + "\n"
