# tieout

A nightly pipeline for SEC Form 4 insider filings. Glue-style PySpark jobs merge each night's
filings into quarter-partitioned Apache Iceberg tables, Great Expectations checks stop a bad batch
before it is merged, and a reconciliation job ties every insider's position out against the
holdings the insider reported, then loads the result into PostgreSQL position tables. Every row
keeps its SEC accession number, so any number can be traced back to the filing it came from.

**What ran and what did not.** Everything below was measured on real SEC filings (15 months, about
260,000 submissions) with Spark 3.5 in local mode, Iceberg 1.10 on the local disk, and
PostgreSQL 17 in Docker. The AWS side (Glue 5.0 jobs and job bookmarks, the Glue Data Catalog,
S3, Athena and Aurora PostgreSQL Serverless v2) is written as Terraform and Glue entry scripts
that call the same code, and is checked by `terraform validate` in CI, but it has **never been
deployed or run on AWS**. Locally, a JSON bookmark store stands in for Glue bookmarks and the
Athena queries run on Spark SQL against the same catalog.

![Insider positions with at least one holdings break: RESULTS_SVG_ALT](docs/results.svg)

## Data

SEC publishes every Form 3, 4 and 5 as tab-separated tables, one zip per quarter
([Insider Transactions Data Sets](https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets)).
`tieout fetch` downloads 2024 Q1 to 2025 Q1; `tieout land` splits them by filing date into one
folder per filing day (`landing/filing_date=YYYY-MM-DD/`), which is what a nightly pull from
EDGAR would have landed. DATA_LINE

## Pipeline

```
landing/filing_date=YYYY-MM-DD/{SUBMISSION,REPORTINGOWNER,NONDERIV_TRANS}.tsv
   │  job 1: ingest_filings   (Glue job bookmark: only drops not yet committed)
   ├─ normalize: typed columns, SEC dates, filing_quarter, landed_drop
   ├─ Great Expectations, per drop ──fail──▶ quarantine/filing_date=…/ (+ _validation.json)
   └─ MERGE INTO glue_catalog.insider.{submissions, reporting_owners, nonderiv_transactions}
        Iceberg v2, PARTITIONED BY (filing_quarter), keys (accession_number[, trans_sk])
   │  job 2: load_positions
   ├─ reconcile (Spark SQL): naive / amendments / splits
   └─ PostgreSQL (Aurora on AWS): positions, position_breaks, split_events, amendments,
      recon_runs, quarantine_log   (replaced in one transaction)
```

* **Incremental runs.** The ingest job reads only the drops its bookmark has not committed, and
  the bookmark moves only after every MERGE succeeded, the same contract as Glue's
  `job.commit()`. On Glue every read is a DynamicFrame read with a `transformation_ctx`, which is
  what Glue bookmarks track ([glue/ingest_filings.py](glue/ingest_filings.py)). Re-running a drop
  is safe: the MERGE keys on accession number (and the row's SEC key), so nothing is duplicated.
* **Lineage.** Every Iceberg row carries `accession_number` and the `landed_drop` it arrived in;
  every break in PostgreSQL carries the accession numbers of both filings it compares.
* **Quarantine.** A drop that fails any expectation is copied to `quarantine/` with the failed
  checks, nothing from it is merged, and it is listed in `quarantine_log`. The bookmark still
  commits it (it is not retried every night); `tieout replay-quarantine DAY` reads it again once
  the feed has been fixed.

The checks ([src/tieout/quality.py](src/tieout/quality.py)): accession-number format, unique
(accession, row) keys, every transaction has its submission, transaction codes, acquired/disposed
flag, direct/indirect flag, non-negative shares and holdings, dates present, form types, issuer
present. QUALITY_LINE

## Reconciling positions against reported holdings

Each Form 4 transaction row also states the holding *after* the transaction. A position is one
insider's holding of one security of one issuer, held one way (issuer, owner, security title,
direct/indirect, nature of ownership). For every filing that touches a position:

```
expected = holding reported on the previous filing + net shares of this filing
break    = |reported holding - expected| > max(1 share, 0.05%)
```

Three rule sets run side by side, so each fix is measured on its own:

| Rule set | What changes |
|---|---|
| `naive` | every Form 4 and 4/A counted as filed |
| `amendments` | a 4/A supersedes, for the positions it reports, the Form 4 it amends (same issuer and owner, filed on the 4/A's `DATE_OF_ORIG_SUB`); counting both double-counts its transactions |
| `splits` | as above, plus stock splits inferred from the filings: a break whose holding jumped by a clean ratio (3:2, 2:1 ... 1:10 ...) that at least two insiders of the same issuer show over overlapping dates. Insiders file no Form 4 for a split, so nothing else in the data records it |

Joint filings (one row reported for several insiders) are left out, because the row cannot be
split between them.

## Results

RESULTS_SECTION

## Run it

Python 3.11, Java 17, Docker. About RUN_MINUTES minutes for the full replay on a MacBook Air
(M-series, 8 GB).

```bash
make postgres                                          # PostgreSQL 17 on localhost:54331
SEC_USER_AGENT="your-name you@example.com" make data   # ~55 MB from sec.gov, then landing
make replay                                            # 62 job runs, 5 filing days each
make report                                            # results/summary.json, docs/results.svg
uv run tieout athena sql/athena/amendments_with_originals.sql
make test                                              # Spark + Iceberg + PostgreSQL tests
```

Single runs: `uv run tieout nightly --through 2024-08-14`. AWS: `make wheel`, upload it to the
artifacts bucket, `terraform apply` in [infra/terraform](infra/terraform) (S3, Glue catalog
database, two Glue jobs chained in a nightly Glue workflow, an Athena workgroup with the queries in
[sql/athena](sql/athena) as named queries, Aurora PostgreSQL Serverless v2 with its password in
Secrets Manager, IAM). Not applied by this repository.

## Layout

```
src/tieout/sec.py                 fetch SEC data sets, land nightly drops, inject faults
src/tieout/jobs/ingest_filings.py job 1: drops -> checks -> Iceberg MERGE (+ bookmark)
src/tieout/quality.py             Great Expectations suites and the quarantine decision
src/tieout/recon.py               reconciliation rules (Spark SQL)
src/tieout/jobs/load_positions.py job 2: reconciliation -> PostgreSQL
src/tieout/schema.sql             PostgreSQL position tables
glue/                             AWS Glue entry scripts (not run here)
infra/terraform/                  AWS infrastructure (validated, not applied)
sql/athena/                       Athena queries (run on Spark SQL in the tests)
results/                          replay log and summary behind every number above
```

## Limits

* The nightly runs were replayed in batches of 5 filing days (62 job runs) to keep the replay
  short; the job itself takes whatever its bookmark has not seen, one night or several.
* The reconciliation recomputes every position on each run (median LOAD_SECONDS s on this data);
  it is not incremental.
* Derivative holdings (options, RSUs) are not reconciled, and a position starts at its first
  filing inside the window, so a break before 2024 is not seen.
* Splits are inferred, not looked up; a split that only one insider of the issuer shows stays an
  open break.
* The quarantined drops in the results are faults injected on purpose (listed in
  `results/summary.json`); no real SEC day failed the checks.

MIT License.
