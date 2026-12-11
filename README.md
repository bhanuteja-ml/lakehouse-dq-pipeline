# lakehouse-dq-pipeline

A Delta Lake lakehouse pipeline with data-quality gates, a quarantine table,
and CDC merges — built the way I build them at work: layered storage, bad
rows quarantined with a reason instead of silently dropped, and incremental
updates instead of full-table reprocessing.

The source data is synthetic encounter-style records with defects injected at
known rates (blank keys, malformed dates, bad amounts, invalid types,
impossible date ranges, plus duplicate re-sends). Because the defects are
known, the pipeline's catch rate is measured against ground truth instead of
asserted.

## Architecture

```
raw feed (all text, as upstream sends it)
        |
        v
  BRONZE  Delta table, landed as-is. The replayable record of what arrived.
        |
        |  DQ gates (first failing gate owns the reason)
        +-------------->  SILVER_QUARANTINE  failed rows + failure_reason
        v
  SILVER  typed, conformed, deduplicated to latest version per key.
          Partitioned by admit_date.
        |
        |  CDC batch applied with Delta MERGE (update / delete / insert)
        v
  GOLD    daily aggregates by encounter type. Partitioned by admit_date.
```

Layer contract:

- **Bronze** never cleans anything. If silver logic changes, bronze is how
  you replay history.
- **Silver** applies five gates in a fixed order: required keys present,
  dates parse, discharge not before admit, amount numeric and in range,
  encounter type in the allowed set. A row that fails any gate goes to
  quarantine with the reason recorded. Passing rows get real types (dates,
  doubles, timestamps) and are deduplicated by `encounter_id`, keeping the
  latest `updated_at` — upstream re-sends corrections, and the correction
  is the later row.
- **Gold** is what analysts read: encounters per day and type, distinct
  patients, total and average billed.
- **CDC** runs through the same gates as the initial load. A defective
  change is quarantined like any other defective row; arriving later does
  not earn it a free pass.

Every run checks the accounting identity:

```
rows_in = silver_rows + quarantined + duplicates_removed
```

If that identity breaks, rows went somewhere nobody can explain. It is the
single most useful assertion in the pipeline.

## Run it

Requires Python 3.11+ and a JDK (17 recommended) for Spark.

```bash
pip install -r requirements.txt
python -m lakehouse_dq.cli run-all
```

That generates the synthetic feed (60,000 base rows, seed 42), builds
bronze/silver/gold under `data/lakehouse/`, applies a CDC batch, and writes
`results/dq_report.json`. Flags: `--rows`, `--seed`, `--data-dir`,
`--results-dir`.

Tests:

```bash
pytest -q
```

Note on Delta jars: by default they resolve through Ivy from Maven Central
on first run. In offline or proxied environments, pre-stage the jars and
point `LAKEHOUSE_DELTA_JARS` at them (comma-separated paths); the session
builder loads them from the classpath instead.

## Results (actual run, seed 42)

Initial load:

| Measure | Count |
|---|---:|
| Rows in (bronze) | 61,800 |
| Defective rows injected | 4,200 |
| Rows quarantined | 4,200 |
| Catch rate | 100% |
| Duplicates removed | 1,800 |
| Silver rows | 55,800 |
| Gold rows (90 days × 4 types) | 360 |
| Accounting identity | holds |

Quarantine by reason — every gate caught exactly its injected defect type:

| Reason | Quarantined | Injected |
|---|---:|---:|
| null_required_field | 1,200 | 1,200 |
| malformed_date | 900 | 900 |
| invalid_amount | 900 | 900 |
| invalid_encounter_type | 600 | 600 |
| discharge_before_admit | 600 | 600 |

CDC batch (4,548 change rows against silver):

| Measure | Count |
|---|---:|
| Silver rows before | 55,800 |
| Updated | 2,790 |
| Deleted | 558 |
| Inserted | 1,175 |
| Quarantined (defective inserts) | 25 |
| Silver rows after | 56,417 |

Partition pruning: a single-day filter (`admit_date = '2025-02-15'`) reads
3 of the silver table's 300 data files.

About the 100% catch rate: the gates are written against the same defect
taxonomy the generator injects, so a perfect score is expected here — it
proves the gates fire and the accounting reconciles, not that real feeds
are this tidy. Each defective row also carries exactly one defect type,
which keeps per-reason attribution exact. Real feeds overlap defects and
invent new ones; the production value of this pattern is the quarantine
table and the accounting identity, which surface new failure modes as
counts instead of silent data loss.

## Layout

```
lakehouse_dq/
  generate.py   synthetic feed + defect injection + ground-truth manifest
  gates.py      DQ gate conditions, quarantine split, dedup
  pipeline.py   Spark session, bronze/silver/gold builds, pruning demo
  cdc.py        CDC application via Delta MERGE
  report.py     DQ report: catch rate, per-reason counts, identity check
  cli.py        run-all entry point
tests/          gate tests (each gate vs its defect) + CDC merge test
results/        dq_report.json from the run above
```

## Limitations

- Local Spark, single node. The patterns (layering, gates, MERGE,
  partitioning) carry to a cluster unchanged; the scale does not.
- Synthetic data with a fixed defect taxonomy. Gate coverage against
  defects nobody thought of is exactly what the quarantine table exists to
  reveal.
- Batch only. No streaming ingestion, no schema-evolution handling beyond
  the fixed raw schema, no late-data watermarking.

## What production adds

- Databricks/Unity Catalog for table governance, lineage, and access
  control; Auto Loader or Structured Streaming for continuous ingestion.
- A declarative expectation suite (Great Expectations or Delta Live Tables
  expectations) versioned alongside the gates, with quarantine-rate alerts
  wired to on-call.
- Schema evolution policy (additive changes auto-merged, breaking changes
  quarantined), plus OPTIMIZE/Z-ORDER maintenance and time-travel-based
  backfills from bronze.
- Quarantine triage workflow: reason-level dashboards, replay tooling for
  fixed rows, and an owner per failure reason.
