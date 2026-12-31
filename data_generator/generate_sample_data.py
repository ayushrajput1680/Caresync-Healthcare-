"""
MedFlow Lakehouse — Original Synthetic Healthcare Data Generator

Generates realistic CSV batches for a multi-clinic network:
  - clinics.csv        (dimension, FULL load)
  - physicians.csv     (dimension, FULL load)
  - patients.csv       (dimension, MERGE on patient_id using updated_at)
  - encounters.csv     (fact, APPEND on encounter_ts)
  - claims.csv         (fact, MERGE on claim_id using updated_at)

Usage:
    python data_generator/generate_sample_data.py --batch initial
    python data_generator/generate_sample_data.py --batch incremental
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parents[1] / "data"

CITIES = [
    ("Mumbai", "MH"), ("Bengaluru", "KA"), ("Hyderabad", "TS"), ("Pune", "MH"),
    ("Chennai", "TN"), ("Delhi", "DL"), ("Ahmedabad", "GJ"), ("Kolkata", "WB"),
    ("Jaipur", "RJ"), ("Kochi", "KL"),
]
SPECIALTIES = [
    "Internal Medicine", "Cardiology", "Orthopedics", "Pediatrics",
    "Neurology", "Dermatology", "ENT", "General Surgery",
]
FIRST_NAMES = [
    "Aarav", "Vivaan", "Aditya", "Rohan", "Kabir", "Anika", "Diya", "Isha",
    "Meera", "Priya", "Rahul", "Siddharth", "Neha", "Sneha", "Vikram", "Arjun",
]
LAST_NAMES = [
    "Sharma", "Patel", "Verma", "Nair", "Iyer", "Reddy", "Kulkarni", "Joshi",
    "Mehta", "Gupta", "Das", "Rao", "Malhotra", "Singh", "Kapoor", "Menon",
]
VISIT_TYPES = ["OPD", "Follow-Up", "Emergency", "Telehealth", "Preventive"]
PAYERS = ["Star Health", "HDFC Ergo", "ICICI Lombard", "Care Health", "Self-Pay"]
CLAIM_STATUSES = ["SUBMITTED", "APPROVED", "PAID", "DENIED", "PENDING"]


def write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_initial() -> None:
    rng = random.Random(2026)
    base_ts = datetime(2026, 1, 15, 9, 0, 0)
    out = DATA_DIR / "initial"

    clinics = []
    for cid in range(1, 21):
        city, state = CITIES[(cid - 1) % len(CITIES)]
        clinics.append({
            "clinic_id": cid,
            "clinic_name": f"MedFlow {city} Clinic {((cid - 1) // len(CITIES)) + 1}",
            "city": city,
            "state": state,
            "tier": "Hub" if cid % 4 == 1 else "Satellite",
            "bed_capacity": rng.choice([25, 40, 60, 80, 120]),
            "updated_at": base_ts.isoformat(),
        })

    physicians = []
    for pid in range(1, 101):
        physicians.append({
            "physician_id": pid,
            "full_name": f"Dr. {rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            "specialty": rng.choice(SPECIALTIES),
            "clinic_id": ((pid - 1) % len(clinics)) + 1,
            "is_active": "true",
            "updated_at": base_ts.isoformat(),
        })

    patients = []
    for pt_id in range(1, 1001):
        dob = date(1955, 1, 1) + timedelta(days=rng.randint(0, 22000))
        city, state = CITIES[rng.randint(0, len(CITIES) - 1)]
        patients.append({
            "patient_id": pt_id,
            "first_name": rng.choice(FIRST_NAMES),
            "last_name": rng.choice(LAST_NAMES),
            "date_of_birth": dob.isoformat(),
            "gender": rng.choice(["F", "M"]),
            "city": city,
            "state": state,
            "primary_clinic_id": rng.randint(1, len(clinics)),
            "payer_name": rng.choice(PAYERS),
            "updated_at": base_ts.isoformat(),
        })

    encounters = []
    claims = []
    for eid in range(1, 3001):
        pt = rng.choice(patients)
        doc = rng.choice(physicians)
        enc_dt = datetime(2026, 1, 1, 8, 0, 0) + timedelta(
            days=rng.randint(0, 14), hours=rng.randint(0, 10), minutes=rng.choice([0, 15, 30, 45])
        )
        billed = round(rng.uniform(450, 18500), 2)
        status = rng.choices(CLAIM_STATUSES, weights=[15, 25, 45, 5, 10])[0]
        paid = round(billed * rng.uniform(0.75, 1.0), 2) if status in ("APPROVED", "PAID") else 0.0

        encounters.append({
            "encounter_id": eid,
            "patient_id": pt["patient_id"],
            "physician_id": doc["physician_id"],
            "clinic_id": doc["clinic_id"],
            "visit_type": rng.choice(VISIT_TYPES),
            "encounter_ts": enc_dt.isoformat(),
            "duration_minutes": rng.choice([15, 20, 30, 45, 60]),
            "diagnosis_code": f"ICD-{rng.randint(100, 999)}",
        })
        claims.append({
            "claim_id": eid,
            "encounter_id": eid,
            "patient_id": pt["patient_id"],
            "payer_name": pt["payer_name"],
            "billed_amount": billed,
            "paid_amount": paid,
            "claim_status": status,
            "updated_at": (enc_dt + timedelta(hours=rng.randint(1, 24))).isoformat(),
        })

    write_csv(out / "clinics.csv", list(clinics[0].keys()), clinics)
    write_csv(out / "physicians.csv", list(physicians[0].keys()), physicians)
    write_csv(out / "patients.csv", list(patients[0].keys()), patients)
    write_csv(out / "encounters.csv", list(encounters[0].keys()), encounters)
    write_csv(out / "claims.csv", list(claims[0].keys()), claims)
    print(f"Generated INITIAL batch in {out}")


def generate_incremental() -> None:
    rng = random.Random(2027)
    inc_ts = datetime(2026, 1, 20, 18, 0, 0)
    out = DATA_DIR / "incremental"

    # 3 new patients + 2 updated existing patients (MERGE demo)
    patients = [
        {
            "patient_id": 1001, "first_name": "Riya", "last_name": "Deshmukh",
            "date_of_birth": "1992-05-11", "gender": "F", "city": "Pune", "state": "MH",
            "primary_clinic_id": 4, "payer_name": "Star Health", "updated_at": inc_ts.isoformat(),
        },
        {
            "patient_id": 1002, "first_name": "Karan", "last_name": "Bhatia",
            "date_of_birth": "1985-11-23", "gender": "M", "city": "Delhi", "state": "DL",
            "primary_clinic_id": 6, "payer_name": "HDFC Ergo", "updated_at": inc_ts.isoformat(),
        },
        {
            "patient_id": 1003, "first_name": "Tanvi", "last_name": "Subramanian",
            "date_of_birth": "1998-03-04", "gender": "F", "city": "Chennai", "state": "TN",
            "primary_clinic_id": 5, "payer_name": "Care Health", "updated_at": inc_ts.isoformat(),
        },
        # Existing patient updates
        {
            "patient_id": 1, "first_name": "Aarav", "last_name": "Sharma",
            "date_of_birth": "1990-02-14", "gender": "M", "city": "Bengaluru", "state": "KA",
            "primary_clinic_id": 2, "payer_name": "ICICI Lombard", "updated_at": inc_ts.isoformat(),
        },
        {
            "patient_id": 2, "first_name": "Priya", "last_name": "Nair",
            "date_of_birth": "1988-09-09", "gender": "F", "city": "Kochi", "state": "KL",
            "primary_clinic_id": 10, "payer_name": "Star Health", "updated_at": inc_ts.isoformat(),
        },
    ]

    # 120 new encounters + matching claims
    encounters = []
    claims = []
    for i in range(120):
        eid = 3001 + i
        enc_dt = datetime(2026, 1, 16, 8, 0, 0) + timedelta(
            days=rng.randint(0, 4), hours=rng.randint(0, 10)
        )
        billed = round(rng.uniform(500, 15000), 2)
        status = rng.choice(["SUBMITTED", "APPROVED", "PAID"])
        paid = round(billed * 0.9, 2) if status == "PAID" else 0.0
        pt_id = rng.randint(1, 1003)
        payer = rng.choice(PAYERS)
        encounters.append({
            "encounter_id": eid,
            "patient_id": pt_id,
            "physician_id": rng.randint(1, 100),
            "clinic_id": rng.randint(1, 20),
            "visit_type": rng.choice(VISIT_TYPES),
            "encounter_ts": enc_dt.isoformat(),
            "duration_minutes": rng.choice([15, 30, 45]),
            "diagnosis_code": f"ICD-{rng.randint(100, 999)}",
        })
        claims.append({
            "claim_id": eid,
            "encounter_id": eid,
            "patient_id": pt_id,
            "payer_name": payer,
            "billed_amount": billed,
            "paid_amount": paid,
            "claim_status": status,
            "updated_at": inc_ts.isoformat(),
        })

    # Also update 2 existing claims to PAID
    for existing_cid in (1, 2):
        claims.append({
            "claim_id": existing_cid,
            "encounter_id": existing_cid,
            "patient_id": 1,
            "payer_name": "Star Health",
            "billed_amount": 5000.0,
            "paid_amount": 4800.0,
            "claim_status": "PAID",
            "updated_at": inc_ts.isoformat(),
        })

    write_csv(out / "patients.csv", list(patients[0].keys()), patients)
    write_csv(out / "encounters.csv", list(encounters[0].keys()), encounters)
    write_csv(out / "claims.csv", list(claims[0].keys()), claims)
    print(f"Generated INCREMENTAL batch in {out}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", choices=["initial", "incremental"], required=True)
    args = parser.parse_args()
    if args.batch == "initial":
        generate_initial()
    else:
        generate_incremental()
