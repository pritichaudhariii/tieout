"""Great Expectations gate for one nightly drop.

A drop is checked as a whole. If any expectation fails, the drop is quarantined: nothing from it
is merged into Iceberg and nothing reaches the PostgreSQL position tables. Thresholds (``mostly``)
were set from the real filings of 2024-2025 so that clean SEC days pass; see the README.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import great_expectations as gx
from great_expectations import expectations as E
from pyspark.sql import DataFrame

TRANS_CODES = list("PSVADFIMCEHOGLWZJKUX")
FORM_TYPES = ["3", "3/A", "4", "4/A", "5", "5/A"]
ACCESSION = r"^\d{10}-\d{2}-\d{6}$"


def transaction_suite() -> list[Any]:
    return [
        E.ExpectTableRowCountToBeBetween(min_value=1),
        E.ExpectColumnValuesToNotBeNull(column="accession_number"),
        E.ExpectColumnValuesToMatchRegex(column="accession_number", regex=ACCESSION),
        E.ExpectCompoundColumnsToBeUnique(column_list=["accession_number", "trans_sk"]),
        E.ExpectColumnValuesToBeInSet(column="has_submission", value_set=[True]),
        E.ExpectColumnValuesToBeInSet(column="trans_code", value_set=TRANS_CODES),
        E.ExpectColumnValuesToBeInSet(column="acq_disp", value_set=["A", "D"], mostly=0.999),
        E.ExpectColumnValuesToBeInSet(column="direct_indirect", value_set=["D", "I"]),
        E.ExpectColumnValuesToNotBeNull(column="trans_date", mostly=0.999),
        E.ExpectColumnValuesToNotBeNull(column="shares", mostly=0.99),
        E.ExpectColumnValuesToBeBetween(column="shares", min_value=0),
        E.ExpectColumnValuesToBeBetween(column="shares_after", min_value=0, mostly=0.999),
        E.ExpectColumnValuesToNotBeNull(column="security_title"),
    ]


def submission_suite() -> list[Any]:
    return [
        E.ExpectTableRowCountToBeBetween(min_value=1),
        E.ExpectColumnValuesToBeUnique(column="accession_number"),
        E.ExpectColumnValuesToMatchRegex(column="accession_number", regex=ACCESSION),
        E.ExpectColumnValuesToBeInSet(column="document_type", value_set=FORM_TYPES),
        E.ExpectColumnValuesToNotBeNull(column="issuer_cik"),
        E.ExpectColumnValuesToNotBeNull(column="filing_date"),
    ]


@dataclass
class Failure:
    table: str
    expectation: str
    column: str | None
    unexpected: int | None
    unexpected_percent: float | None


@dataclass
class QualityReport:
    success: bool
    failures: list[Failure] = field(default_factory=list)
    checked: int = 0


class Gate:
    """One ephemeral GX context per job run, reused for every drop in the run."""

    def __init__(self) -> None:
        self.ctx = gx.get_context(mode="ephemeral")
        ds = self.ctx.data_sources.add_spark(name="nightly_drop")
        self._validations = {}
        for table, suite in (
            ("nonderiv_transactions", transaction_suite()),
            ("submissions", submission_suite()),
        ):
            asset = ds.add_dataframe_asset(name=table)
            batch = asset.add_batch_definition_whole_dataframe(f"{table}_batch")
            s = self.ctx.suites.add(gx.ExpectationSuite(name=table, expectations=suite))
            self._validations[table] = self.ctx.validation_definitions.add(
                gx.ValidationDefinition(name=f"{table}_check", data=batch, suite=s)
            )

    def check(self, frames: dict[str, DataFrame]) -> QualityReport:
        report = QualityReport(success=True)
        for table, vd in self._validations.items():
            result = vd.run(batch_parameters={"dataframe": frames[table]})
            # GX persists the batch; drop it, or a re-delivered drop with the same path would be
            # served from the cache instead of the new file.
            frames[table].unpersist()
            report.checked += len(result.results)
            for r in result.results:
                if r.success:
                    continue
                report.success = False
                cfg = r.expectation_config
                assert cfg is not None
                kwargs = cfg.kwargs
                col = kwargs.get("column") or ",".join(kwargs.get("column_list", []) or [])
                report.failures.append(
                    Failure(
                        table=table,
                        expectation=cfg.type,
                        column=col or None,
                        unexpected=r.result.get("unexpected_count"),
                        unexpected_percent=r.result.get("unexpected_percent"),
                    )
                )
        return report
