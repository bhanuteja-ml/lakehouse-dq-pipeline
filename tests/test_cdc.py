"""CDC tests: MERGE must update, delete, insert, and quarantine bad changes."""

from lakehouse_dq.cdc import apply_cdc
from lakehouse_dq.gates import apply_gates, dedup_latest
from lakehouse_dq.pipeline import RAW_COLUMNS, rows_to_df

BASE = {
    "encounter_id": "ENC-000001",
    "patient_id": "PAT-00001",
    "facility_id": "FAC-01",
    "encounter_type": "inpatient",
    "admit_date": "2025-02-10",
    "discharge_date": "2025-02-12",
    "diagnosis_code": "J18.9",
    "billed_amount": "1200.00",
    "payer_type": "commercial",
    "updated_at": "2025-02-12T08:00:00",
    "source_system": "ehr_feed_a",
}


def row(**overrides):
    r = dict(BASE)
    r.update(overrides)
    return r


def make_silver(spark, tmp_path, rows):
    df = rows_to_df(spark, rows, RAW_COLUMNS)
    passed, quarantined = apply_gates(df)
    silver_path = str(tmp_path / "silver")
    quarantine_path = str(tmp_path / "quarantine")
    dedup_latest(passed).write.format("delta").mode("overwrite").partitionBy(
        "admit_date"
    ).save(silver_path)
    quarantined.write.format("delta").mode("overwrite").save(quarantine_path)
    return silver_path, quarantine_path


def test_cdc_update_delete_insert_and_quarantine(spark, tmp_path):
    silver_path, quarantine_path = make_silver(
        spark,
        tmp_path,
        [
            row(encounter_id="ENC-000001", billed_amount="1200.00"),
            row(encounter_id="ENC-000002", billed_amount="800.00"),
            row(encounter_id="ENC-000003", billed_amount="500.00"),
        ],
    )

    cdc_rows = [
        # Update ENC-000001's amount.
        {**row(encounter_id="ENC-000001", billed_amount="1500.00",
               updated_at="2025-03-01T08:00:00"), "op": "U"},
        # Delete ENC-000002.
        {**row(encounter_id="ENC-000002"), "op": "D"},
        # Insert a new encounter.
        {**row(encounter_id="ENC-000010", billed_amount="300.00"), "op": "I"},
        # Defective insert: blank patient_id must quarantine, not insert.
        {**row(encounter_id="ENC-000011", patient_id=""), "op": "I"},
    ]
    result = apply_cdc(spark, cdc_rows, silver_path, quarantine_path)

    assert result["silver_rows_before"] == 3
    assert result["updated"] == 1
    assert result["deleted"] == 1
    assert result["inserted"] == 1
    assert result["quarantined"] == 1
    assert result["silver_rows_after"] == 3  # 3 - 1 deleted + 1 inserted

    silver = {
        r["encounter_id"]: r["billed_amount"]
        for r in spark.read.format("delta").load(silver_path).collect()
    }
    assert silver == {"ENC-000001": 1500.00, "ENC-000003": 500.00, "ENC-000010": 300.00}

    quarantine = spark.read.format("delta").load(quarantine_path).collect()
    assert [r["encounter_id"] for r in quarantine] == ["ENC-000011"]
    assert quarantine[0]["failure_reason"] == "null_required_field"
