"""Test fixtures: a Spark session with its own Iceberg warehouse, and a writer for SEC-format drops.

The drops are small hand-made filings in exactly the column layout of SEC's data sets, so the
tests run the same read -> check -> MERGE -> reconcile code as the real replay.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from tieout.config import CATALOG, DATABASE, Paths, spark_session

SUB_COLS = [
    "ACCESSION_NUMBER",
    "FILING_DATE",
    "PERIOD_OF_REPORT",
    "DATE_OF_ORIG_SUB",
    "NO_SECURITIES_OWNED",
    "NOT_SUBJECT_SEC16",
    "FORM3_HOLDINGS_REPORTED",
    "FORM4_TRANS_REPORTED",
    "DOCUMENT_TYPE",
    "ISSUERCIK",
    "ISSUERNAME",
    "ISSUERTRADINGSYMBOL",
    "REMARKS",
    "AFF10B5ONE",
]
OWN_COLS = [
    "ACCESSION_NUMBER",
    "RPTOWNERCIK",
    "RPTOWNERNAME",
    "RPTOWNER_RELATIONSHIP",
    "RPTOWNER_TITLE",
    "RPTOWNER_TXT",
    "RPTOWNER_STREET1",
    "RPTOWNER_STREET2",
    "RPTOWNER_CITY",
    "RPTOWNER_STATE",
    "RPTOWNER_ZIPCODE",
    "RPTOWNER_STATE_DESC",
    "FILE_NUMBER",
]
TX_COLS = [
    "ACCESSION_NUMBER",
    "NONDERIV_TRANS_SK",
    "SECURITY_TITLE",
    "SECURITY_TITLE_FN",
    "TRANS_DATE",
    "TRANS_DATE_FN",
    "DEEMED_EXECUTION_DATE",
    "DEEMED_EXECUTION_DATE_FN",
    "TRANS_FORM_TYPE",
    "TRANS_CODE",
    "EQUITY_SWAP_INVOLVED",
    "EQUITY_SWAP_TRANS_CD_FN",
    "TRANS_TIMELINESS",
    "TRANS_TIMELINESS_FN",
    "TRANS_SHARES",
    "TRANS_SHARES_FN",
    "TRANS_PRICEPERSHARE",
    "TRANS_PRICEPERSHARE_FN",
    "TRANS_ACQUIRED_DISP_CD",
    "TRANS_ACQUIRED_DISP_CD_FN",
    "SHRS_OWND_FOLWNG_TRANS",
    "SHRS_OWND_FOLWNG_TRANS_FN",
    "VALU_OWND_FOLWNG_TRANS",
    "VALU_OWND_FOLWNG_TRANS_FN",
    "DIRECT_INDIRECT_OWNERSHIP",
    "DIRECT_INDIRECT_OWNERSHIP_FN",
    "NATURE_OF_OWNERSHIP",
    "NATURE_OF_OWNERSHIP_FN",
]


def sec_day(d: date) -> str:
    return d.strftime("%d-%b-%Y").upper()


@dataclass
class Tx:
    code: str
    shares: float
    after: float
    acq: str = ""  # default from code
    title: str = "Common Stock"
    di: str = "D"
    nature: str = ""
    trans_date: date | None = None


@dataclass
class Filing:
    acc: str
    filed: date
    issuer: str
    owners: list[str]
    txs: list[Tx] = field(default_factory=list)
    form: str = "4"
    orig: date | None = None


_sk = iter(range(1, 10**9))


def write_drop(landing: Path, filings: list[Filing]) -> str:
    """Write filings (all with the same filing date) as one landed drop; returns the day."""
    day = filings[0].filed
    assert all(f.filed == day for f in filings)
    folder = landing / f"filing_date={day.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    sub, own, tx = [SUB_COLS], [OWN_COLS], [TX_COLS]
    for f in filings:
        r = dict.fromkeys(SUB_COLS, "")
        r.update(
            ACCESSION_NUMBER=f.acc,
            FILING_DATE=sec_day(f.filed),
            PERIOD_OF_REPORT=sec_day(f.filed),
            DOCUMENT_TYPE=f.form,
            ISSUERCIK=f.issuer,
            ISSUERNAME=f"Issuer {f.issuer}",
            ISSUERTRADINGSYMBOL="TST",
            DATE_OF_ORIG_SUB=sec_day(f.orig) if f.orig else "",
        )
        sub.append([r[c] for c in SUB_COLS])
        for o in f.owners:
            r = dict.fromkeys(OWN_COLS, "")
            r.update(
                ACCESSION_NUMBER=f.acc,
                RPTOWNERCIK=o,
                RPTOWNERNAME=f"Owner {o}",
                RPTOWNER_RELATIONSHIP="Officer",
            )
            own.append([r[c] for c in OWN_COLS])
        for t in f.txs:
            acq = t.acq or ("D" if t.code in "SFGD" else "A")
            r = dict.fromkeys(TX_COLS, "")
            r.update(
                ACCESSION_NUMBER=f.acc,
                NONDERIV_TRANS_SK=str(next(_sk)),
                SECURITY_TITLE=t.title,
                TRANS_DATE=sec_day(t.trans_date or f.filed),
                TRANS_FORM_TYPE="4",
                TRANS_CODE=t.code,
                EQUITY_SWAP_INVOLVED="0",
                TRANS_SHARES=str(t.shares),
                TRANS_PRICEPERSHARE="10.0",
                TRANS_ACQUIRED_DISP_CD=acq,
                SHRS_OWND_FOLWNG_TRANS=str(t.after),
                DIRECT_INDIRECT_OWNERSHIP=t.di,
                NATURE_OF_OWNERSHIP=t.nature,
            )
            tx.append([r[c] for c in TX_COLS])
    for name, rows in (("SUBMISSION", sub), ("REPORTINGOWNER", own), ("NONDERIV_TRANS", tx)):
        (folder / f"{name}.tsv").write_text("\n".join("\t".join(r) for r in rows) + "\n")
    return day.isoformat()


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    os.environ.setdefault("TIEOUT_SHUFFLE", "2")
    os.environ.setdefault("TIEOUT_DRIVER_MEMORY", "1g")
    s = spark_session(tmp_path_factory.mktemp("warehouse"), app="tieout-tests")
    yield s
    s.stop()


@pytest.fixture
def lake(tmp_path: Path, spark: SparkSession) -> Paths:
    """Fresh landing folder and bookmark file, and empty Iceberg tables, for each test."""
    for t in ("submissions", "reporting_owners", "nonderiv_transactions"):
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{DATABASE}.{t} PURGE")
    p = Paths(tmp_path)
    p.landing.mkdir(parents=True)
    return p
