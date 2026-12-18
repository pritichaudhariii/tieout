"""tieout command line.

tieout fetch --first 2024q1 --last 2025q1     download SEC quarterly data sets
tieout land [--fault 2024-08-14:duplicated]   split them into one drop per filing day
tieout nightly [--through 2024-08-14]         one job run: ingest pending drops, reload positions
tieout replay --every 7                       run the job repeatedly over every landed drop
tieout replay-quarantine 2024-08-14 ...       read quarantined drops again after fixing them
tieout athena sql/athena/<query>.sql          run an Athena query against the local catalog
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from tieout import sec
from tieout.bookmarks import BookmarkStore
from tieout.config import paths, pg_dsn, spark_session
from tieout.jobs import ingest_filings, load_positions


def _nightly(spark: Any, through: str | None) -> dict[str, Any]:
    p = paths()
    ing = ingest_filings.run(spark, p, through=through)
    out: dict[str, Any] = {"through": through, "ingest": asdict(ing)}
    if ing.drops_loaded or ing.drops_quarantined:
        load = load_positions.run(
            spark, pg_dsn(), through=through, quarantined=ing.drops_quarantined
        )
        out["load"] = {
            "rows": load.rows,
            "seconds": load.seconds,
            "stats": [asdict(s) | {"pct": s.pct} for s in load.stats],
        }
    return out


def cmd_fetch(a: argparse.Namespace) -> None:
    for z in sec.fetch(paths().sec, sec.quarters(a.first, a.last)):
        print(z)


def cmd_land(a: argparse.Namespace) -> None:
    p = paths()
    days = sec.land(sorted(p.sec.glob("*_form345.zip")), p.landing)
    for f in a.fault or []:
        day, kind = f.split(":")
        sec.inject_fault(p.landing, day, kind)
    print(f"{len(days)} drops, {days[0]} .. {days[-1]}")


def cmd_nightly(a: argparse.Namespace) -> None:
    spark = spark_session(paths().warehouse)
    print(json.dumps(_nightly(spark, a.through), indent=1, default=str))


def cmd_replay(a: argparse.Namespace) -> None:
    p = paths()
    days = sec.drops(p.landing)
    cuts = days[a.every - 1 :: a.every]
    if not cuts or cuts[-1] != days[-1]:
        cuts.append(days[-1])
    spark = spark_session(p.warehouse)
    log = Path(a.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    # Appends, and runs that find nothing new (already bookmarked) are not logged, so a replay
    # that was stopped can be started again and carries on where the bookmark is.
    with log.open("a") as fh:
        for i, through in enumerate(cuts, 1):
            run = _nightly(spark, through)
            if not run["ingest"]["drops_loaded"] and not run["ingest"]["drops_quarantined"]:
                continue
            fh.write(json.dumps(run, default=str) + "\n")
            fh.flush()
            ing = run["ingest"]
            stats = {s["mode"]: s["pct"] for s in run.get("load", {}).get("stats", [])}
            print(
                f"[{i}/{len(cuts)}] {through} loaded={len(ing['drops_loaded'])} "
                f"quarantined={list(ing['drops_quarantined'])} {stats} "
                f"({time.time() - t0:.0f}s)",
                flush=True,
            )


def cmd_replay_quarantine(a: argparse.Namespace) -> None:
    p = paths()
    store = BookmarkStore(p.bookmarks)
    for day in a.days:
        store.release(ingest_filings.JOB, day)
    spark = spark_session(p.warehouse)
    run = _nightly(spark, None) | {"replayed_from_quarantine": a.days}
    with Path(a.log).open("a") as fh:
        fh.write(json.dumps(run, default=str) + "\n")
    print(json.dumps(run, indent=1, default=str))


def cmd_athena(a: argparse.Namespace) -> None:
    spark = spark_session(paths().warehouse)
    spark.sql("USE glue_catalog.insider")
    spark.sql(Path(a.file).read_text().strip().rstrip(";")).show(a.rows, truncate=60)


def cmd_report(a: argparse.Namespace) -> None:
    from tieout import report

    p = paths()
    spark = spark_session(p.warehouse)
    summary = report.build(spark, pg_dsn(), Path(a.log), p.landing / "_faults.json")
    Path("results").mkdir(exist_ok=True)
    Path("results/summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    Path("docs").mkdir(exist_ok=True)
    Path("docs/results.svg").write_text(report.svg(summary))
    print(json.dumps(summary["reconciliation"], indent=1, default=str))


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="tieout")
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch")
    f.add_argument("--first", default="2024q1")
    f.add_argument("--last", default="2025q1")
    f.set_defaults(fn=cmd_fetch)
    la = sub.add_parser("land")
    la.add_argument("--fault", action="append", help="DAY:KIND, KIND in " + ",".join(sec.FAULTS))
    la.set_defaults(fn=cmd_land)
    n = sub.add_parser("nightly")
    n.add_argument("--through")
    n.set_defaults(fn=cmd_nightly)
    r = sub.add_parser("replay")
    r.add_argument("--every", type=int, default=7, help="filing days per job run")
    r.add_argument("--log", default="results/replay.jsonl")
    r.set_defaults(fn=cmd_replay)
    q = sub.add_parser("replay-quarantine")
    q.add_argument("days", nargs="+")
    q.add_argument("--log", default="results/replay.jsonl")
    q.set_defaults(fn=cmd_replay_quarantine)
    at = sub.add_parser("athena")
    at.add_argument("file")
    at.add_argument("--rows", type=int, default=20)
    at.set_defaults(fn=cmd_athena)
    rp = sub.add_parser("report")
    rp.add_argument("--log", default="results/replay.jsonl")
    rp.set_defaults(fn=cmd_report)
    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
