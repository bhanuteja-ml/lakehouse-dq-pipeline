"""Synthetic source-data generation with known, measurable defects.

The generator produces encounter-style records the way a messy upstream feed
would deliver them: everything arrives as text, some rows are broken in
specific ways, and some rows are re-sent duplicates. Every defect is injected
at a known rate and recorded in a ground-truth manifest, so the pipeline's
data-quality gates can be scored honestly (catch rate = defective rows
quarantined / defective rows injected).

Design choice: each defective row carries exactly one defect type. Real feeds
overlap defects, but single-defect rows make per-reason catch rates exact
instead of hand-waved. The README calls this out as a simplification.

All data is synthetic. IDs are sequential fakes (ENC-000001, PAT-000123);
there is no real patient data anywhere in this project.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, timedelta

ENCOUNTER_TYPES = ["inpatient", "outpatient", "emergency", "telehealth"]
PAYER_TYPES = ["commercial", "medicare", "medicaid", "self_pay"]
# Small set of plausible-looking diagnosis codes. Synthetic labels only.
DIAGNOSIS_CODES = ["J18.9", "I10", "E11.9", "M54.5", "J06.9", "K21.9", "F32.1", "N39.0"]
FACILITIES = [f"FAC-{i:02d}" for i in range(1, 9)]
SOURCE_SYSTEMS = ["ehr_feed_a", "ehr_feed_b", "claims_hub"]

# Defect injection rates (fraction of base rows), one defect type per row.
DEFECT_RATES = {
    "null_required_field": 0.020,   # patient_id or encounter_id blanked
    "malformed_date": 0.015,        # admit_date unparseable
    "invalid_amount": 0.015,        # negative / absurd / non-numeric billed_amount
    "invalid_encounter_type": 0.010,  # value outside the allowed set
    "discharge_before_admit": 0.010,  # discharge_date earlier than admit_date
}
DUPLICATE_RATE = 0.030  # extra re-sent copies of existing rows (dedup targets)

MALFORMED_DATES = ["2025-13-45", "N/A", "32/01/2025", "2025-02-30", ""]
INVALID_AMOUNTS = ["-450.00", "99999999.00", "unknown", "$1,200.00", ""]
INVALID_TYPES = ["observation", "urgent_care", "INPATIENT ", "unknown"]


@dataclass
class GeneratedBatch:
    """One raw batch plus the ground truth needed to score the DQ gates."""

    rows: list[dict]
    manifest: dict = field(default_factory=dict)


def _clean_row(rng: random.Random, idx: int, start: date, span_days: int) -> dict:
    admit = start + timedelta(days=rng.randrange(span_days))
    # ~12% of encounters are still open (no discharge yet) — legitimate null.
    if rng.random() < 0.12:
        discharge = ""
    else:
        discharge = (admit + timedelta(days=rng.randrange(0, 14))).isoformat()
    amount = round(rng.uniform(80, 45000), 2)
    updated = admit + timedelta(days=rng.randrange(0, 5))
    return {
        "encounter_id": f"ENC-{idx:06d}",
        "patient_id": f"PAT-{rng.randrange(1, 20000):05d}",
        "facility_id": rng.choice(FACILITIES),
        "encounter_type": rng.choice(ENCOUNTER_TYPES),
        "admit_date": admit.isoformat(),
        "discharge_date": discharge,
        "diagnosis_code": rng.choice(DIAGNOSIS_CODES),
        "billed_amount": f"{amount:.2f}",
        "payer_type": rng.choice(PAYER_TYPES),
        "updated_at": f"{updated.isoformat()}T08:00:00",
        "source_system": rng.choice(SOURCE_SYSTEMS),
    }


def _inject_defect(rng: random.Random, row: dict, defect: str) -> dict:
    row = dict(row)
    if defect == "null_required_field":
        row[rng.choice(["patient_id", "encounter_id"])] = ""
    elif defect == "malformed_date":
        row["admit_date"] = rng.choice(MALFORMED_DATES)
    elif defect == "invalid_amount":
        row["billed_amount"] = rng.choice(INVALID_AMOUNTS)
    elif defect == "invalid_encounter_type":
        row["encounter_type"] = rng.choice(INVALID_TYPES)
    elif defect == "discharge_before_admit":
        admit = date.fromisoformat(row["admit_date"])
        row["discharge_date"] = (admit - timedelta(days=rng.randrange(1, 10))).isoformat()
    else:  # pragma: no cover - guard against typos in DEFECT_RATES
        raise ValueError(f"unknown defect type: {defect}")
    return row


def generate_batch(
    n_rows: int = 60_000,
    seed: int = 42,
    start: date = date(2025, 1, 1),
    span_days: int = 90,
) -> GeneratedBatch:
    """Generate a raw batch with injected defects and duplicate re-sends.

    Returns the rows (all values as strings, like a raw text feed) and a
    manifest with ground-truth counts for scoring the DQ gates.
    """
    rng = random.Random(seed)
    base = [_clean_row(rng, i + 1, start, span_days) for i in range(n_rows)]

    # Assign defect types without replacement so each defective row has
    # exactly one defect and per-reason catch rates stay exact.
    indices = list(range(n_rows))
    rng.shuffle(indices)
    cursor = 0
    defect_counts: dict[str, int] = {}
    for defect, rate in DEFECT_RATES.items():
        count = int(n_rows * rate)
        defect_counts[defect] = count
        for idx in indices[cursor : cursor + count]:
            base[idx] = _inject_defect(rng, base[idx], defect)
        cursor += count
    defective_rows = cursor

    # Duplicate re-sends: copy clean rows, bump updated_at later, tweak the
    # amount slightly (the "corrected re-send" pattern). Dedup must keep the
    # later copy. Duplicates are drawn only from non-defective rows so the
    # dedup count is unambiguous.
    clean_indices = indices[cursor:]
    n_dupes = int(n_rows * DUPLICATE_RATE)
    dupe_sources = rng.sample(clean_indices, n_dupes)
    dupes = []
    for idx in dupe_sources:
        copy = dict(base[idx])
        amount = float(copy["billed_amount"]) * rng.uniform(0.95, 1.05)
        copy["billed_amount"] = f"{amount:.2f}"
        upd = date.fromisoformat(copy["updated_at"][:10]) + timedelta(days=rng.randrange(1, 4))
        copy["updated_at"] = f"{upd.isoformat()}T09:30:00"
        dupes.append(copy)

    rows = base + dupes
    rng.shuffle(rows)

    manifest = {
        "seed": seed,
        "base_rows": n_rows,
        "total_rows_written": len(rows),
        "defective_rows": defective_rows,
        "defect_counts": defect_counts,
        "duplicate_copies": n_dupes,
        "clean_unique_rows_expected_in_silver": n_rows - defective_rows,
    }
    return GeneratedBatch(rows=rows, manifest=manifest)


def generate_cdc_batch(
    silver_keys: list[str],
    seed: int = 7,
    update_rate: float = 0.05,
    delete_rate: float = 0.01,
    n_inserts: int = 1_200,
    start: date = date(2025, 4, 1),
    span_days: int = 30,
    defective_inserts: int = 25,
) -> GeneratedBatch:
    """Generate a CDC batch against existing silver keys.

    Mix: updates to existing encounters (full new row image, op='U'),
    deletes (op='D', key only), and brand-new encounters (op='I'). A small
    number of inserts are deliberately defective so the CDC path also
    exercises the quarantine gates.
    """
    rng = random.Random(seed)
    keys = list(silver_keys)
    rng.shuffle(keys)
    n_updates = int(len(keys) * update_rate)
    n_deletes = int(len(keys) * delete_rate)
    update_keys = keys[:n_updates]
    delete_keys = keys[n_updates : n_updates + n_deletes]

    rows: list[dict] = []
    for key in update_keys:
        row = _clean_row(rng, 0, start, span_days)
        row["encounter_id"] = key
        row["op"] = "U"
        rows.append(row)
    for key in delete_keys:
        row = {col: "" for col in _clean_row(rng, 0, start, span_days)}
        row["encounter_id"] = key
        row["op"] = "D"
        rows.append(row)

    insert_start_id = 900_000
    for i in range(n_inserts):
        row = _clean_row(rng, insert_start_id + i, start, span_days)
        row["op"] = "I"
        rows.append(row)
    # Defective inserts: blank patient_id on the first N inserts.
    insert_rows = [r for r in rows if r["op"] == "I"]
    for row in insert_rows[:defective_inserts]:
        row["patient_id"] = ""

    rng.shuffle(rows)
    manifest = {
        "seed": seed,
        "updates": n_updates,
        "deletes": n_deletes,
        "inserts": n_inserts,
        "defective_inserts": defective_inserts,
        "total_cdc_rows": len(rows),
    }
    return GeneratedBatch(rows=rows, manifest=manifest)
