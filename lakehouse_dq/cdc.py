"""Change-data-capture (CDC) application via Delta MERGE.

Instead of reprocessing the whole silver table every run, a CDC batch
carries only what changed: updates (full new row image), deletes, and new
inserts. One Delta ``MERGE`` applies all three atomically:

- matched + ``op='D'``  -> delete the silver row
- matched + ``op='U'``  -> update the silver row
- not matched           -> insert (covers ``op='I'`` and updates whose key
  silver has never seen — a late-arriving first version)

CDC rows go through the same DQ gates as the initial load. A defective CDC
row is quarantined with a reason, exactly like a defective initial row;
bad changes do not get a free pass just because they arrive later.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse_dq.gates import apply_gates
from lakehouse_dq.pipeline import RAW_COLUMNS, rows_to_df


def apply_cdc(
    spark: SparkSession,
    cdc_rows: list[dict],
    silver_path: str,
    quarantine_path: str,
) -> dict:
    """Apply one CDC batch to silver. Returns before/after accounting."""
    silver = DeltaTable.forPath(spark, silver_path)
    silver_df = spark.read.format("delta").load(silver_path)
    rows_before = silver_df.count()

    raw = rows_to_df(spark, cdc_rows, RAW_COLUMNS + ["op"])
    changes = raw.filter(F.col("op").isin("I", "U"))
    deletes = raw.filter(F.col("op") == "D")

    # Gate the insert/update images; quarantine failures with reasons.
    passed, quarantined = apply_gates(changes.drop("op"))
    # Re-attach op for the merge (apply_gates preserves row identity via key;
    # join back on encounter_id — CDC keys are unique within a batch).
    ops = changes.select("encounter_id", "op")
    passed = passed.join(ops, on="encounter_id", how="left")
    quarantined_count = quarantined.count()
    if quarantined_count:
        quarantined.write.format("delta").mode("append").save(quarantine_path)

    # Pre-merge accounting so the report can state exactly what the MERGE did.
    silver_keys = silver_df.select("encounter_id")
    matched_updates = (
        passed.filter(F.col("op") == "U")
        .join(silver_keys, on="encounter_id", how="inner")
        .count()
    )
    matched_deletes = deletes.join(silver_keys, on="encounter_id", how="inner").count()
    inserted = (
        passed.join(silver_keys, on="encounter_id", how="left_anti").count()
    )

    merge_source = passed.unionByName(
        deletes.withColumn("admit_date", F.lit(None).cast("date"))
        .withColumn("discharge_date", F.lit(None).cast("date"))
        .withColumn("billed_amount", F.lit(None).cast("double"))
        .withColumn("updated_at", F.lit(None).cast("timestamp")),
        allowMissingColumns=True,
    )

    (
        silver.alias("t")
        .merge(merge_source.alias("s"), "t.encounter_id = s.encounter_id")
        .whenMatchedDelete(condition="s.op = 'D'")
        .whenMatchedUpdateAll(condition="s.op = 'U'")
        .whenNotMatchedInsertAll(condition="s.op IN ('I', 'U')")
        .execute()
    )

    rows_after = spark.read.format("delta").load(silver_path).count()
    return {
        "silver_rows_before": rows_before,
        "silver_rows_after": rows_after,
        "cdc_rows_received": raw.count(),
        "updated": matched_updates,
        "deleted": matched_deletes,
        "inserted": inserted,
        "quarantined": quarantined_count,
    }
