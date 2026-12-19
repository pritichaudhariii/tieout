"""Reconciliation rules on hand-made filings with known answers."""

from datetime import date

from pyspark.sql import SparkSession

from tieout.config import Paths
from tieout.jobs import ingest_filings
from tieout.recon import reconcile

from .conftest import Filing, Tx, write_drop

ISS, OTHER = "0000000100", "0000000200"


def acc(n: int) -> str:
    return f"0000000009-24-{n:06d}"


def load(spark: SparkSession, lake: Paths, filings: list[Filing]) -> None:
    by_day: dict[date, list[Filing]] = {}
    for f in filings:
        by_day.setdefault(f.filed, []).append(f)
    for fs in by_day.values():
        write_drop(lake.landing, fs)
    res = ingest_filings.run(spark, lake)
    assert not res.drops_quarantined, res.drops_quarantined


def stats(spark: SparkSession) -> dict[str, tuple[int, int]]:
    return {s.mode: (s.positions, s.broken) for s in reconcile(spark).stats}


def test_consistent_chain_has_no_break(spark: SparkSession, lake: Paths) -> None:
    load(
        spark,
        lake,
        [
            Filing(acc(1), date(2024, 1, 5), ISS, ["1"], [Tx("P", 100, 1100)]),
            Filing(acc(2), date(2024, 2, 5), ISS, ["1"], [Tx("S", 300, 800), Tx("A", 50, 850)]),
            Filing(acc(3), date(2024, 3, 5), ISS, ["1"], [Tx("F", 50, 800)]),
        ],
    )
    assert stats(spark) == {"naive": (1, 0), "amendments": (1, 0), "splits": (1, 0)}


def test_amendment_counted_twice_breaks_until_superseded(spark: SparkSession, lake: Paths) -> None:
    load(
        spark,
        lake,
        [
            Filing(acc(1), date(2024, 1, 5), ISS, ["1"], [Tx("P", 100, 1100)]),
            Filing(acc(2), date(2024, 2, 5), ISS, ["1"], [Tx("S", 100, 1000)]),
            # 4/A re-reports the 2024-02-05 filing (corrected price): same shares, same holding.
            Filing(
                acc(3),
                date(2024, 2, 9),
                ISS,
                ["1"],
                [Tx("S", 100, 1000)],
                form="4/A",
                orig=date(2024, 2, 5),
            ),
            Filing(acc(4), date(2024, 3, 5), ISS, ["1"], [Tx("P", 10, 1010)]),
        ],
    )
    rec = reconcile(spark)
    s = {x.mode: (x.positions, x.broken) for x in rec.stats}
    assert s["naive"] == (1, 1)
    assert s["amendments"] == (1, 0)
    pairs = {(r["original_accession"], r["amendment_accession"]) for r in rec.amendments.collect()}
    assert pairs == {(acc(2), acc(3))}


def test_split_needs_two_insiders_of_the_same_issuer(spark: SparkSession, lake: Paths) -> None:
    filings = []
    for i, owner in enumerate(["1", "2"]):
        filings += [
            Filing(acc(10 + i), date(2024, 1, 5), ISS, [owner], [Tx("P", 100, 1000)]),
            # 2:1 split in between: 1000 -> 2000, then sells 200.
            Filing(acc(20 + i), date(2024, 4, 5), ISS, [owner], [Tx("S", 200, 1800)]),
        ]
    # Another issuer where only one insider shows a 3x jump: not corroborated, stays open.
    filings += [
        Filing(acc(30), date(2024, 1, 5), OTHER, ["3"], [Tx("P", 100, 1000)]),
        Filing(acc(31), date(2024, 4, 5), OTHER, ["3"], [Tx("S", 100, 2900)]),
    ]
    load(spark, lake, filings)
    rec = reconcile(spark)
    s = {x.mode: (x.positions, x.broken) for x in rec.stats}
    assert s["amendments"] == (3, 3)
    assert s["splits"] == (3, 1)
    ev = [(r["issuer_cik"], r["factor"], r["owners"]) for r in rec.splits.collect()]
    assert ev == [(ISS, 2.0, 2)]
    open_ = rec.breaks.where("status = 'open'").collect()
    assert [
        (r["issuer_cik"], r["accession_number"], r["prev_accession_number"]) for r in open_
    ] == [(OTHER, acc(31), acc(30))]


def test_reverse_split_and_positions_are_separate(spark: SparkSession, lake: Paths) -> None:
    filings = []
    for i, owner in enumerate(["1", "2"]):
        filings += [
            Filing(
                acc(40 + i),
                date(2024, 1, 5),
                ISS,
                [owner],
                [Tx("P", 1000, 20000), Tx("P", 5, 5, di="I", nature="By Trust")],
            ),
            Filing(acc(50 + i), date(2024, 6, 5), ISS, [owner], [Tx("A", 10, 2010)]),  # 1:10
        ]
    load(spark, lake, filings)
    s = stats(spark)
    # Direct and trust holdings are separate positions; only the direct ones have two filings.
    assert s["amendments"] == (2, 2) and s["splits"] == (2, 0)


def test_joint_filings_are_left_out(spark: SparkSession, lake: Paths) -> None:
    load(
        spark,
        lake,
        [
            Filing(acc(60), date(2024, 1, 5), ISS, ["1", "2"], [Tx("P", 100, 1100)]),
            Filing(acc(61), date(2024, 2, 5), ISS, ["1", "2"], [Tx("P", 100, 5000)]),
        ],
    )
    assert stats(spark)["naive"] == (0, 0)


def test_per_filing_and_touched_subsets(spark: SparkSession, lake: Paths) -> None:
    from tieout.recon import per_filing, touched_subsets

    filings = []
    for i, owner in enumerate(["1", "2"]):  # 2:1 split seen by two insiders
        filings += [
            Filing(acc(70 + i), date(2024, 1, 5), ISS, [owner], [Tx("P", 100, 1000)]),
            Filing(acc(80 + i), date(2024, 3, 5), ISS, [owner], [Tx("S", 200, 1800)]),
        ]
    filings += [  # one insider at another issuer: 5-share gap (0.5%), then a 300-share gap
        Filing(acc(90), date(2024, 1, 5), OTHER, ["3"], [Tx("P", 100, 1000)]),
        Filing(acc(91), date(2024, 2, 5), OTHER, ["3"], [Tx("P", 100, 1105)]),
        Filing(acc(92), date(2024, 9, 5), OTHER, ["3"], [Tx("P", 100, 1505)]),
    ]
    load(spark, lake, filings)
    reconcile(spark)
    m = {(r["mode"], r["measure"]): (r["comparisons"], r["broken"]) for r in per_filing(spark)}
    assert m[("naive", "exact")] == (4, 4)
    assert m[("splits", "exact")] == (4, 2)  # split breaks explained
    assert m[("splits", "tolerance_1pct")] == (4, 1)  # the 0.5% gap passes at 1%
    assert m[("splits", "tolerance_1pct_gap_le_90d")] == (3, 0)  # 213-day gap left out
    sub = {r["subset"]: r for r in touched_subsets(spark)}
    assert (sub["split"]["before_broken"], sub["split"]["after_broken"]) == (2, 0)
    assert sub["amendment"]["before_positions"] == 0
