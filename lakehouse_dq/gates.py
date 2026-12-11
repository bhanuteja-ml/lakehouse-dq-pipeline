"""Data-quality gates for the bronze -> silver transition.

Rules of the house:

1. **Quarantine, never silently drop.** A row that fails a gate lands in the
   quarantine table with a machine-readable ``failure_reason``. Dropping bad
   rows without a trace is how pipelines lose data nobody can account for.
2. **First failing gate wins the reason.** Gates run in a fixed order and the
   reason recorded is the first gate the row failed. That keeps per-reason
   counts additive and auditable.
3. **Gates are pure column conditions.** Each gate is a Spark ``Column``
   expression, so the same logic runs in the pipeline and in unit tests
   without a table round-trip.

Gate order matters for attribution: ``null_required_field`` covers blank
keys, while a blank/unparseable ``admit_date`` is reported as
``malformed_date`` (it is a date problem, not a missing-key problem).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.column import Column

ALLOWED_ENCOUNTER_TYPES = ["inpatient", "outpatient", "emergency", "telehealth"]
MAX_BILLED_AMOUNT = 10_000_000.0


def _blank(col: str) -> Column:
    return F.col(col).isNull() | (F.trim(F.col(col)) == "")


def gate_null_required_field() -> Column:
    """encounter_id and patient_id must be present."""
    return _blank("encounter_id") | _blank("patient_id")


def gate_malformed_date() -> Column:
    """admit_date must parse; discharge_date must parse when present."""
    admit_bad = F.to_date("admit_date").isNull()
    discharge_bad = (~_blank("discharge_date")) & F.to_date("discharge_date").isNull()
    return admit_bad | discharge_bad


def gate_discharge_before_admit() -> Column:
    return F.to_date("discharge_date") < F.to_date("admit_date")


def gate_invalid_amount() -> Column:
    """billed_amount must be numeric and inside a plausible range."""
    amount = F.col("billed_amount").cast("double")
    return amount.isNull() | (amount < 0) | (amount > MAX_BILLED_AMOUNT)


def gate_invalid_encounter_type() -> Column:
    return ~F.col("encounter_type").isin(ALLOWED_ENCOUNTER_TYPES)


# Ordered (reason, condition) pairs. Order defines reason attribution.
# Built lazily: PySpark column expressions need an active SparkContext,
# which does not exist at import time.
def gates() -> list[tuple[str, Column]]:
    return [
        ("null_required_field", gate_null_required_field()),
        ("malformed_date", gate_malformed_date()),
        ("discharge_before_admit", gate_discharge_before_admit()),
        ("invalid_amount", gate_invalid_amount()),
        ("invalid_encounter_type", gate_invalid_encounter_type()),
    ]


def failure_reason_expr() -> Column:
    """First-failing-gate reason, or null when the row passes every gate."""
    expr = F.lit(None).cast("string")
    for reason, condition in reversed(gates()):
        expr = F.when(condition, F.lit(reason)).otherwise(expr)
    return expr


def apply_gates(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split raw rows into (passed, quarantined).

    Passed rows are returned with silver types applied (dates as ``date``,
    amount as ``double``, ``updated_at`` as ``timestamp``). Quarantined rows
    keep their raw string values plus ``failure_reason`` so an operator can
    see exactly what arrived.
    """
    scored = raw.withColumn("failure_reason", failure_reason_expr())
    quarantined = scored.filter(F.col("failure_reason").isNotNull())
    passed = (
        scored.filter(F.col("failure_reason").isNull())
        .drop("failure_reason")
        .withColumn("admit_date", F.to_date("admit_date"))
        .withColumn("discharge_date", F.to_date("discharge_date"))
        .withColumn("billed_amount", F.col("billed_amount").cast("double"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )
    return passed, quarantined


def dedup_latest(df: DataFrame, key: str = "encounter_id") -> DataFrame:
    """Keep the most recently updated row per key.

    Upstream feeds re-send corrected rows; the correction is identified by a
    later ``updated_at``. Ties are broken deterministically by billed_amount
    so re-runs produce identical output.
    """
    window = Window.partitionBy(key).orderBy(
        F.col("updated_at").desc(), F.col("billed_amount").desc()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
