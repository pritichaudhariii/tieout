import io
import json
import zipfile
from pathlib import Path

import pytest

from tieout import sec
from tieout.bookmarks import BookmarkStore


def test_quarters_span_years() -> None:
    assert sec.quarters("2024q3", "2025q2") == ["2024q3", "2024q4", "2025q1", "2025q2"]


def test_bookmark_moves_only_on_commit(tmp_path: Path) -> None:
    store = BookmarkStore(tmp_path / "b.json")
    days = ["2024-01-02", "2024-01-03", "2024-01-04"]
    assert store.pending("job", days) == days
    store.commit("job", loaded=["2024-01-02"], quarantined=["2024-01-03"])
    assert store.pending("job", days) == ["2024-01-04"]
    assert store.state("job").quarantined == ["2024-01-03"]
    assert store.state("job").runs == 1
    store.release("job", "2024-01-03")
    assert store.pending("job", days) == ["2024-01-03", "2024-01-04"]
    assert store.state("job").quarantined == []
    assert store.pending("other-job", days) == days  # bookmarks are per job


def _zip(path: Path) -> None:
    sub = (
        "ACCESSION_NUMBER\tFILING_DATE\tX\n"
        "0000000001-24-000001\t02-JAN-2024\ta\n0000000001-24-000002\t03-JAN-2024\tb\n"
    )
    own = "ACCESSION_NUMBER\tRPTOWNERCIK\n0000000001-24-000001\t1\n0000000001-24-000002\t2\n"
    tx = (
        "ACCESSION_NUMBER\tTRANS_FORM_TYPE\tTRANS_CODE\n"
        "0000000001-24-000001\t4\tP\n0000000001-24-000002\t4\tS\n0000000001-24-000002\t4\tS\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SUBMISSION.tsv", sub)
        z.writestr("REPORTINGOWNER.tsv", own)
        z.writestr("NONDERIV_TRANS.tsv", tx)
    path.write_bytes(buf.getvalue())


def test_land_splits_by_filing_day_and_faults(tmp_path: Path) -> None:
    z = tmp_path / "2024q1_form345.zip"
    _zip(z)
    landing = tmp_path / "landing"
    assert sec.land([z], landing) == ["2024-01-02", "2024-01-03"]
    assert sec.land([z], landing) == ["2024-01-02", "2024-01-03"]  # idempotent
    d2 = landing / "filing_date=2024-01-03"
    assert (d2 / "NONDERIV_TRANS.tsv").read_text().count("\n") == 3  # header + 2 rows

    sec.inject_fault(landing, "2024-01-03", "duplicated")
    assert (d2 / "NONDERIV_TRANS.tsv").read_text().count("\n") == 5
    sec.inject_fault(landing, "2024-01-02", "shifted_columns")
    row = (landing / "filing_date=2024-01-02" / "NONDERIV_TRANS.tsv").read_text().splitlines()[1]
    assert row.split("\t")[1] == "P"  # TRANS_CODE moved into the TRANS_FORM_TYPE column
    assert json.loads((landing / "_faults.json").read_text()) == {
        "2024-01-02": "shifted_columns",
        "2024-01-03": "duplicated",
    }
    with pytest.raises(ValueError):
        sec.inject_fault(landing, "2024-01-02", "nope")
