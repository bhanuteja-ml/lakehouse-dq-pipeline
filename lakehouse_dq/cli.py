"""Command-line entry point.

Usage:
    python -m lakehouse_dq.cli run-all [--rows N] [--seed S] [--data-dir DIR]

Runs the full flow: generate -> bronze -> silver (+quarantine) -> gold ->
CDC batch -> rebuilt gold -> DQ report (results/dq_report.json).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from lakehouse_dq.cdc import apply_cdc
from lakehouse_dq.generate import generate_batch, generate_cdc_batch
from lakehouse_dq.pipeline import (
    RAW_COLUMNS,
    build_gold,
    build_silver,
    build_spark,
    partition_pruning_demo,
    rows_to_df,
    write_bronze,
)
from lakehouse_dq.report import build_report, print_report, quarantine_by_reason, write_report


def run_all(rows: int, seed: int, data_dir: Path, results_dir: Path) -> dict:
    spark = build_spark()
    try:
        bronze_path = str(data_dir / "bronze")
        silver_path = str(data_dir / "silver")
        quarantine_path = str(data_dir / "silver_quarantine")
        gold_path = str(data_dir / "gold")

        batch = generate_batch(n_rows=rows, seed=seed)
        raw_df = rows_to_df(spark, batch.rows, RAW_COLUMNS)
        write_bronze(raw_df, bronze_path)

        stage_counts = build_silver(spark, bronze_path, silver_path, quarantine_path)
        gold_rows = build_gold(spark, silver_path, gold_path)
        stage_counts["gold_rows"] = gold_rows

        # Score the initial load before CDC appends its own quarantines.
        by_reason = quarantine_by_reason(spark, quarantine_path)

        # CDC: second batch of updates/deletes/inserts against silver keys.
        silver_keys = [
            r["encounter_id"]
            for r in spark.read.format("delta").load(silver_path)
            .select("encounter_id")
            .collect()
        ]
        cdc_batch = generate_cdc_batch(silver_keys)
        cdc_result = apply_cdc(spark, cdc_batch.rows, silver_path, quarantine_path)
        cdc_result["ground_truth"] = cdc_batch.manifest
        build_gold(spark, silver_path, gold_path)  # gold reflects post-CDC silver

        pruning = partition_pruning_demo(silver_path, "2025-02-15")

        report = build_report(
            batch.manifest, stage_counts, by_reason, cdc_result, pruning
        )
        out = write_report(report, results_dir / "dq_report.json")
        print_report(report)
        print(f"\nReport written to {out}")
        return report
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Lakehouse DQ pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run-all", help="generate data and run the full pipeline")
    run.add_argument("--rows", type=int, default=60_000)
    run.add_argument("--seed", type=int, default=42)
    run.add_argument("--data-dir", type=Path, default=Path("data/lakehouse"))
    run.add_argument("--results-dir", type=Path, default=Path("results"))
    args = parser.parse_args()

    if args.command == "run-all":
        run_all(args.rows, args.seed, args.data_dir, args.results_dir)


if __name__ == "__main__":
    main()
