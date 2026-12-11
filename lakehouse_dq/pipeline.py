"""Bronze -> Silver -> Gold pipeline on Delta Lake (local mode).

Layer contract:

- **Bronze** is the raw feed, landed as-is. Nothing is cleaned here; bronze
  is the replayable record of what upstream actually sent.
- **Silver** is cleaned and conformed: typed columns, DQ gates applied,
  duplicates resolved to the latest version. Rows that fail a gate go to
  ``silver_quarantine`` with a reason — they are never silently dropped.
- **Gold** is the presentation layer: daily aggregates analysts and
  downstream models read.

Silver and gold are partitioned by ``admit_date`` so date-filtered queries
prune files instead of scanning the whole table.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse_dq.gates import apply_gates, dedup_latest

RAW_COLUMNS = [
    "encounter_id",
    "patient_id",
    "facility_id",
    "encounter_type",
    "admit_date",
    "discharge_date",
    "diagnosis_code",
    "billed_amount",
    "payer_type",
    "updated_at",
    "source_system",
]


def build_spark(app_name: str = "lakehouse-dq-pipeline") -> SparkSession:
    """Local Spark session with Delta Lake extensions enabled.

    By default the Delta jars are resolved through Ivy
    (``configure_spark_with_delta_pip``), which needs network access to
    Maven Central on first run. In offline or proxied environments, set
    ``LAKEHOUSE_DELTA_JARS`` to a comma-separated list of pre-staged Delta
    jar paths and those are used directly instead.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "1g")
        # Local mode only: bind the driver to loopback so RPC stays on-box
        # even when the host's hostname resolves oddly.
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )
    local_jars = os.environ.get("LAKEHOUSE_DELTA_JARS")
    if local_jars:
        # Classpath loading (not spark.jars): in local mode the driver and
        # executors share a JVM, so extraClassPath is equivalent and avoids
        # the RPC jar-upload step entirely.
        classpath = local_jars.replace(",", ":")
        return (
            builder.config("spark.driver.extraClassPath", classpath)
            .config("spark.executor.extraClassPath", classpath)
            .getOrCreate()
        )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def rows_to_df(spark: SparkSession, rows: list[dict], columns: list[str]) -> DataFrame:
    """Build a raw (all-string) DataFrame from generated row dicts.

    Rows are written to a temporary JSONL file and read back with Spark's
    JVM-side JSON reader under an explicit all-string schema. Landing data
    as files first mirrors how real feeds arrive (and keeps every value a
    string, exactly as a raw text feed would deliver it).
    """
    schema = StructType([StructField(col, StringType(), True) for col in columns])
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".jsonl", delete=False
    ) as fh:
        for row in rows:
            fh.write(json.dumps({col: row.get(col, "") for col in columns}) + "\n")
        path = fh.name
    return spark.read.schema(schema).json(path)


def write_bronze(df: DataFrame, bronze_path: str) -> int:
    """Land raw rows in bronze exactly as received (append-only semantics)."""
    df.write.format("delta").mode("overwrite").save(bronze_path)
    return df.count()


def build_silver(spark: SparkSession, bronze_path: str, silver_path: str,
                 quarantine_path: str) -> dict:
    """Apply DQ gates + dedup; write silver and quarantine Delta tables.

    Returns stage counts for the DQ report.
    """
    bronze = spark.read.format("delta").load(bronze_path)
    rows_in = bronze.count()

    passed, quarantined = apply_gates(bronze)
    quarantined.write.format("delta").mode("overwrite").save(quarantine_path)
    quarantined_count = quarantined.count()

    passed_count = passed.count()
    silver = dedup_latest(passed)
    silver_count = silver.count()

    (
        silver.write.format("delta")
        .mode("overwrite")
        .partitionBy("admit_date")
        .save(silver_path)
    )
    return {
        "rows_in": rows_in,
        "rows_passed_gates": passed_count,
        "rows_quarantined": quarantined_count,
        "duplicates_removed": passed_count - silver_count,
        "silver_rows": silver_count,
    }


def build_gold(spark: SparkSession, silver_path: str, gold_path: str) -> int:
    """Daily encounter aggregates by type — the presentation table."""
    silver = spark.read.format("delta").load(silver_path)
    gold = (
        silver.groupBy("admit_date", "encounter_type")
        .agg(
            F.count("*").alias("encounter_count"),
            F.countDistinct("patient_id").alias("distinct_patients"),
            F.round(F.sum("billed_amount"), 2).alias("total_billed"),
            F.round(F.avg("billed_amount"), 2).alias("avg_billed"),
        )
        .orderBy("admit_date", "encounter_type")
    )
    (
        gold.write.format("delta")
        .mode("overwrite")
        .partitionBy("admit_date")
        .save(gold_path)
    )
    return gold.count()


def partition_pruning_demo(silver_path: str, one_day: str) -> dict:
    """Count data files a single-day query must read vs. the whole table.

    Delta partitions are directories named ``admit_date=YYYY-MM-DD``. A query
    filtered to one day only opens that directory's files. This counts real
    files on disk — no hand-waving.
    """
    root = Path(silver_path)
    all_files = sorted(root.rglob("*.parquet"))
    day_dir = root / f"admit_date={one_day}"
    day_files = sorted(day_dir.rglob("*.parquet")) if day_dir.exists() else []
    return {
        "table": "silver",
        "filter": f"admit_date = '{one_day}'",
        "total_data_files": len(all_files),
        "files_read_for_one_day": len(day_files),
    }
