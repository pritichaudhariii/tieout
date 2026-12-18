"""Fetch the SEC "Insider Transactions Data Sets" and land them as nightly drops.

SEC publishes every Form 3/4/5 filing as tab-separated tables, one zip per quarter:
https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets

A production pipeline would pull new filings from EDGAR every night. Here the quarterly zips are
split by ``FILING_DATE`` into one landing folder per filing day, which is exactly what that nightly
pull would have landed, so the Glue job sees the filings in the order and batches they arrived.
"""

from __future__ import annotations

import io
import json
import os
import time
import urllib.request
import zipfile
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

URL = "https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/{q}_form345.zip"
TABLES = ("SUBMISSION", "REPORTINGOWNER", "NONDERIV_TRANS")
FAULTS = ("shifted_columns", "duplicated", "truncated")


def quarters(first: str, last: str) -> list[str]:
    """``quarters("2024q1", "2024q3") -> ["2024q1", "2024q2", "2024q3"]``"""
    y, q = int(first[:4]), int(first[5])
    out = []
    while f"{y}q{q}" <= last:
        out.append(f"{y}q{q}")
        y, q = (y + 1, 1) if q == 4 else (y, q + 1)
    return out


def fetch(sec_dir: Path, qs: list[str]) -> list[Path]:
    """Download quarterly zips. SEC asks automated clients to send a User-Agent with a contact
    address; set ``SEC_USER_AGENT`` (for example ``"your-name you@example.com"``)."""
    ua = os.environ.get("SEC_USER_AGENT")
    if not ua:
        raise SystemExit("set SEC_USER_AGENT='<name> <email>' (SEC fair-access policy)")
    sec_dir.mkdir(parents=True, exist_ok=True)
    out = []
    for q in qs:
        target = sec_dir / f"{q}_form345.zip"
        if not target.exists():
            req = urllib.request.Request(URL.format(q=q), headers={"User-Agent": ua})
            with urllib.request.urlopen(req, timeout=120) as r:
                target.write_bytes(r.read())
            time.sleep(0.5)  # stay far below SEC's 10 requests/second
        out.append(target)
    return out


def _parse_date(s: str) -> date:
    return datetime.strptime(s, "%d-%b-%Y").date()  # noqa: DTZ007 - a calendar date


def land(zips: list[Path], landing: Path) -> list[str]:
    """Split quarterly zips into ``landing/filing_date=YYYY-MM-DD/<TABLE>.tsv``. Idempotent."""
    days: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    headers: dict[str, str] = {}
    for z in sorted(zips):
        with zipfile.ZipFile(z) as zf:
            acc_day: dict[str, str] = {}
            for table in TABLES:
                with zf.open(f"{table}.tsv") as fh:
                    text = io.TextIOWrapper(fh, encoding="utf-8", newline="")
                    header = text.readline().rstrip("\r\n")
                    headers[table] = header
                    for line in text:
                        line = line.rstrip("\r\n")
                        if not line:
                            continue
                        acc = line.split("\t", 1)[0]
                        if table == "SUBMISSION":
                            day = _parse_date(line.split("\t", 2)[1]).isoformat()
                            acc_day[acc] = day
                        else:
                            day = acc_day.get(acc, "")
                            if not day:
                                continue
                        days[day][table].append(line)
    for day, tables in days.items():
        folder = landing / f"filing_date={day}"
        folder.mkdir(parents=True, exist_ok=True)
        for table in TABLES:
            rows = tables.get(table, [])
            (folder / f"{table}.tsv").write_text(
                headers[table] + "\n" + "".join(r + "\n" for r in rows), encoding="utf-8"
            )
    return sorted(days)


def inject_fault(landing: Path, day: str, kind: str) -> None:
    """Corrupt one landed drop the way real feeds break, and record it in ``_faults.json``.

    * ``shifted_columns``: one column missing from every transaction row (an export bug), so
      every later value sits one column to the left;
    * ``duplicated``: the transaction file delivered twice into the same drop;
    * ``truncated``: the submission file cut off halfway, leaving orphan transactions.
    """
    if kind not in FAULTS:
        raise ValueError(f"unknown fault {kind!r}; choose from {FAULTS}")
    folder = landing / f"filing_date={day}"
    trans = folder / "NONDERIV_TRANS.tsv"
    header, *rows = trans.read_text(encoding="utf-8").splitlines()
    if kind == "shifted_columns":
        cols = header.split("\t")
        drop = cols.index("TRANS_FORM_TYPE")
        rows = ["\t".join(c for i, c in enumerate(r.split("\t")) if i != drop) + "\t" for r in rows]
        trans.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    elif kind == "duplicated":
        trans.write_text("\n".join([header, *rows, *rows]) + "\n", encoding="utf-8")
    else:
        sub = folder / "SUBMISSION.tsv"
        sh, *srows = sub.read_text(encoding="utf-8").splitlines()
        sub.write_text("\n".join([sh, *srows[: len(srows) // 2]]) + "\n", encoding="utf-8")
    manifest = landing / "_faults.json"
    faults = json.loads(manifest.read_text()) if manifest.exists() else {}
    faults[day] = kind
    manifest.write_text(json.dumps(faults, indent=2, sort_keys=True) + "\n")


def drops(landing: Path) -> list[str]:
    return sorted(p.name.split("=", 1)[1] for p in landing.glob("filing_date=*") if p.is_dir())
