"""Gate tests: each gate must catch its own defect type, and clean rows
must pass untouched (no false positives)."""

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


def reasons_for(spark, rows):
    df = rows_to_df(spark, rows, RAW_COLUMNS)
    passed, quarantined = apply_gates(df)
    reasons = {r["encounter_id"]: r["failure_reason"] for r in quarantined.collect()}
    return passed, reasons


def test_clean_row_passes(spark):
    passed, reasons = reasons_for(spark, [row()])
    assert passed.count() == 1
    assert reasons == {}


def test_open_encounter_null_discharge_passes(spark):
    passed, reasons = reasons_for(spark, [row(discharge_date="")])
    assert passed.count() == 1
    assert reasons == {}


def test_null_required_field(spark):
    _, reasons = reasons_for(spark, [row(patient_id="")])
    assert reasons == {"ENC-000001": "null_required_field"}


def test_malformed_date(spark):
    _, reasons = reasons_for(spark, [row(admit_date="2025-13-45")])
    assert reasons == {"ENC-000001": "malformed_date"}


def test_blank_admit_date_is_malformed_date_not_null_key(spark):
    _, reasons = reasons_for(spark, [row(admit_date="")])
    assert reasons == {"ENC-000001": "malformed_date"}


def test_discharge_before_admit(spark):
    _, reasons = reasons_for(spark, [row(discharge_date="2025-02-01")])
    assert reasons == {"ENC-000001": "discharge_before_admit"}


def test_invalid_amount_variants(spark):
    rows = [
        row(encounter_id="ENC-000001", billed_amount="-5.00"),
        row(encounter_id="ENC-000002", billed_amount="unknown"),
        row(encounter_id="ENC-000003", billed_amount="99999999.00"),
    ]
    _, reasons = reasons_for(spark, rows)
    assert set(reasons.values()) == {"invalid_amount"}
    assert len(reasons) == 3


def test_invalid_encounter_type(spark):
    _, reasons = reasons_for(spark, [row(encounter_type="observation")])
    assert reasons == {"ENC-000001": "invalid_encounter_type"}


def test_first_failing_gate_wins_reason(spark):
    # Blank patient AND bad amount: the earlier gate (null key) owns the reason.
    _, reasons = reasons_for(spark, [row(patient_id="", billed_amount="-1")])
    assert reasons == {"ENC-000001": "null_required_field"}


def test_passed_rows_are_typed(spark):
    passed, _ = reasons_for(spark, [row()])
    types = dict(passed.dtypes)
    assert types["admit_date"] == "date"
    assert types["billed_amount"] == "double"
    assert types["updated_at"] == "timestamp"


def test_dedup_keeps_latest_update(spark):
    rows = [
        row(billed_amount="1000.00", updated_at="2025-02-12T08:00:00"),
        row(billed_amount="1100.00", updated_at="2025-02-14T08:00:00"),
        row(encounter_id="ENC-000002"),
    ]
    df = rows_to_df(spark, rows, RAW_COLUMNS)
    passed, _ = apply_gates(df)
    deduped = dedup_latest(passed)
    assert deduped.count() == 2
    kept = {r["encounter_id"]: r["billed_amount"] for r in deduped.collect()}
    assert kept["ENC-000001"] == 1100.00
