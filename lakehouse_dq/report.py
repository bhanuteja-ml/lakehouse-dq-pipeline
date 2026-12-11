"""Data-quality reporting: score the gates against ground truth.

Because the generator injects defects at known rates and records them in a
manifest, the report can state an actual catch rate instead of a vibe:

    catch_rate = defective rows quarantined / defective rows injected

It also reports quarantine counts by reason and checks the accounting
identity every pipeline run should satisfy:

    rows_in = silver_rows + quarantined + duplicates_removed
"""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def quarantine_by_reason(spark: SparkSession, quarantine_path: str) -> dict[str, int]:
    q = spark.read.format("delta").load(quarantine_path)
    rows = q.groupBy("failure_reason").count().collect()
    return {r["failure_reason"]: r["count"] for r in rows}


def build_report(
    manifest: dict,
    stage_counts: dict,
    by_reason: dict[str, int],
    cdc_result: dict | None = None,
    pruning: dict | None = None,
) -> dict:
    defective_injected = manifest["defective_rows"]
    quarantined_initial = stage_counts["rows_quarantined"]
    catch_rate = (
        quarantined_initial / defective_injected if defective_injected else 1.0
    )
    accounting_ok = (
        stage_counts["rows_in"]
        == stage_counts["silver_rows"]
        + stage_counts["rows_quarantined"]
        + stage_counts["duplicates_removed"]
    )
    report = {
        "ground_truth": {
            "base_rows": manifest["base_rows"],
            "defective_rows_injected": defective_injected,
            "defect_counts": manifest["defect_counts"],
            "duplicate_copies_injected": manifest["duplicate_copies"],
        },
        "pipeline": stage_counts,
        "quarantine_by_reason": by_reason,
        "catch_rate": round(catch_rate, 4),
        "accounting_identity_holds": accounting_ok,
    }
    if cdc_result is not None:
        report["cdc"] = cdc_result
    if pruning is not None:
        report["partition_pruning"] = pruning
    return report


def write_report(report: dict, out_path: str | Path) -> Path:
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n")
    return out


def print_report(report: dict) -> None:
    gt = report["ground_truth"]
    pipe = report["pipeline"]
    print("=== Data-quality report ===")
    print(f"Rows in (bronze):        {pipe['rows_in']:,}")
    print(f"Defective rows injected: {gt['defective_rows_injected']:,}")
    print(f"Rows quarantined:        {pipe['rows_quarantined']:,}")
    print(f"Catch rate:              {report['catch_rate']:.2%}")
    print("Quarantine by reason:")
    for reason, count in sorted(report["quarantine_by_reason"].items()):
        injected = gt["defect_counts"].get(reason, "?")
        print(f"  {reason:<24} quarantined={count:,}  injected={injected}")
    print(f"Duplicates removed:      {pipe['duplicates_removed']:,}")
    print(f"Silver rows:             {pipe['silver_rows']:,}")
    print(f"Accounting identity:     {'OK' if report['accounting_identity_holds'] else 'FAILED'}")
    if "cdc" in report:
        cdc = report["cdc"]
        print("--- CDC ---")
        print(f"Silver before/after:     {cdc['silver_rows_before']:,} -> {cdc['silver_rows_after']:,}")
        print(f"Updated: {cdc['updated']:,}  Deleted: {cdc['deleted']:,}  "
              f"Inserted: {cdc['inserted']:,}  Quarantined: {cdc['quarantined']:,}")
    if "partition_pruning" in report:
        p = report["partition_pruning"]
        print("--- Partition pruning ---")
        print(f"{p['filter']}: reads {p['files_read_for_one_day']} of "
              f"{p['total_data_files']} data files")
