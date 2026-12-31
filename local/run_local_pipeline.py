"""
MedFlow Lakehouse — Zero-Dependency Local Runner (SQLite + Python stdlib)

Runs the exact Bronze -> Silver (FULL / APPEND / MERGE) -> Gold -> Data Quality
pipeline locally against CSV batches in `data/{initial,incremental}/`.

Usage:
    python local/run_local_pipeline.py --batch initial
    python local/run_local_pipeline.py --batch incremental
"""

from __future__ import annotations

import argparse
import csv
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
DB_PATH = Path(__file__).resolve().parent / "medflow_local.db"

TABLE_CONFIG = [
    ("clinics", "FULL", "clinic_id"),
    ("physicians", "FULL", "physician_id"),
    ("patients", "MERGE", "patient_id"),
    ("encounters", "APPEND", "encounter_id"),
    ("claims", "MERGE", "claim_id"),
]


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def ensure_audit(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ops_pipeline_audit (
            run_id         TEXT,
            layer          TEXT,
            table_name     TEXT,
            load_mode      TEXT,
            rows_processed INTEGER,
            status         TEXT,
            executed_at    TEXT
        )
        """
    )
    conn.commit()


def create_table_if_needed(conn: sqlite3.Connection, table_name: str, cols: list[str], pk: str | None = None) -> None:
    defs = [f'"{c}" TEXT PRIMARY KEY' if (pk and c == pk) else f'"{c}" TEXT' for c in cols]
    conn.execute(f'CREATE TABLE IF NOT EXISTS "{table_name}" ({", ".join(defs)})')


def ingest_bronze_and_silver(conn: sqlite3.Connection, batch: str, run_id: str) -> None:
    batch_dir = DATA_DIR / batch
    now = utc_now()

    for tbl, mode, pk in TABLE_CONFIG:
        csv_path = batch_dir / f"{tbl}.csv"
        if not csv_path.exists():
            print(f"  [SKIP] {tbl}: no file in batch '{batch}'")
            continue

        with csv_path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            cols = next(reader)
            rows = [tuple(r) for r in reader if r]

        # Bronze: immutable append
        b_cols = cols + ["_batch_name", "_ingested_at"]
        create_table_if_needed(conn, f"bronze_{tbl}", b_cols)
        conn.executemany(
            f'INSERT INTO "bronze_{tbl}" VALUES ({", ".join(["?"] * len(b_cols))})',
            [r + (batch, now) for r in rows],
        )

        # Silver: FULL / APPEND / MERGE
        s_cols = cols + ["_silver_updated_at"]
        s_rows = [r + (now,) for r in rows]
        s_tbl = f"silver_{tbl}"
        if mode == "FULL":
            conn.execute(f'DROP TABLE IF EXISTS "{s_tbl}"')
            create_table_if_needed(conn, s_tbl, s_cols, pk=pk)
            conn.executemany(
                f'INSERT INTO "{s_tbl}" VALUES ({", ".join(["?"] * len(s_cols))})',
                s_rows,
            )
        elif mode == "APPEND":
            create_table_if_needed(conn, s_tbl, s_cols, pk=pk)
            conn.executemany(
                f'INSERT OR IGNORE INTO "{s_tbl}" VALUES ({", ".join(["?"] * len(s_cols))})',
                s_rows,
            )
        elif mode == "MERGE":
            create_table_if_needed(conn, s_tbl, s_cols, pk=pk)
            col_list = ", ".join(f'"{c}"' for c in s_cols)
            updates = ", ".join(f'"{c}" = excluded."{c}"' for c in s_cols if c != pk)
            conn.executemany(
                f"""
                INSERT INTO "{s_tbl}" ({col_list})
                VALUES ({", ".join(["?"] * len(s_cols))})
                ON CONFLICT("{pk}") DO UPDATE SET {updates}
                """,
                s_rows,
            )

        conn.execute(
            "INSERT INTO ops_pipeline_audit VALUES (?, 'BRONZE_TO_SILVER', ?, ?, ?, 'SUCCESS', ?)",
            (run_id, tbl, mode, len(rows), now),
        )
        print(f"  [OK] {tbl:<12} mode={mode:<6} rows={len(rows):,}")

    conn.commit()


def build_gold(conn: sqlite3.Connection, run_id: str) -> None:
    now = utc_now()
    conn.executescript(
        """
        DROP TABLE IF EXISTS gold_clinic_revenue_daily;
        CREATE TABLE gold_clinic_revenue_daily AS
        SELECT
            CAST(c.clinic_id AS INTEGER) AS clinic_id,
            c.clinic_name,
            c.city,
            c.state,
            SUBSTR(e.encounter_ts, 1, 10) AS service_date,
            COUNT(DISTINCT e.encounter_id) AS encounter_count,
            COUNT(DISTINCT e.patient_id) AS unique_patients,
            ROUND(SUM(CAST(cl.billed_amount AS REAL)), 2) AS total_billed,
            ROUND(SUM(CAST(cl.paid_amount AS REAL)), 2) AS total_paid,
            ROUND(SUM(CAST(cl.billed_amount AS REAL) - CAST(cl.paid_amount AS REAL)), 2) AS outstanding_balance
        FROM silver_encounters e
        JOIN silver_clinics c ON e.clinic_id = c.clinic_id
        LEFT JOIN silver_claims cl ON e.encounter_id = cl.encounter_id
        GROUP BY c.clinic_id, c.clinic_name, c.city, c.state, SUBSTR(e.encounter_ts, 1, 10);

        DROP TABLE IF EXISTS gold_patient_encounter_summary;
        CREATE TABLE gold_patient_encounter_summary AS
        WITH enc_agg AS (
            SELECT patient_id, COUNT(*) AS total_encounters, MAX(SUBSTR(encounter_ts, 1, 10)) AS last_visit_date
            FROM silver_encounters
            GROUP BY patient_id
        ),
        claim_agg AS (
            SELECT
                patient_id,
                ROUND(SUM(CAST(billed_amount AS REAL)), 2) AS total_billed,
                ROUND(SUM(CAST(paid_amount AS REAL)), 2) AS total_paid
            FROM silver_claims
            GROUP BY patient_id
        )
        SELECT
            CAST(p.patient_id AS INTEGER) AS patient_id,
            p.first_name || ' ' || p.last_name AS full_name,
            p.gender,
            p.city,
            p.state,
            p.payer_name,
            COALESCE(ea.total_encounters, 0) AS total_encounters,
            ea.last_visit_date,
            COALESCE(ca.total_billed, 0.0) AS total_billed,
            COALESCE(ca.total_paid, 0.0) AS total_paid,
            ROUND(COALESCE(ca.total_billed, 0.0) - COALESCE(ca.total_paid, 0.0), 2) AS outstanding_balance
        FROM silver_patients p
        LEFT JOIN enc_agg ea ON p.patient_id = ea.patient_id
        LEFT JOIN claim_agg ca ON p.patient_id = ca.patient_id;

        DROP TABLE IF EXISTS gold_physician_utilization;
        CREATE TABLE gold_physician_utilization AS
        SELECT
            CAST(ph.physician_id AS INTEGER) AS physician_id,
            ph.full_name AS physician_name,
            ph.specialty,
            c.clinic_name,
            COUNT(e.encounter_id) AS total_encounters,
            COUNT(DISTINCT e.patient_id) AS unique_patients,
            ROUND(AVG(CAST(e.duration_minutes AS REAL)), 1) AS avg_duration_minutes
        FROM silver_physicians ph
        JOIN silver_clinics c ON ph.clinic_id = c.clinic_id
        LEFT JOIN silver_encounters e ON ph.physician_id = e.physician_id
        GROUP BY ph.physician_id, ph.full_name, ph.specialty, c.clinic_name;
        """
    )
    for g in ("gold_clinic_revenue_daily", "gold_patient_encounter_summary", "gold_physician_utilization"):
        cnt = conn.execute(f"SELECT COUNT(*) FROM {g}").fetchone()[0]
        conn.execute(
            "INSERT INTO ops_pipeline_audit VALUES (?, 'GOLD', ?, 'FULL', ?, 'SUCCESS', ?)",
            (run_id, g, cnt, now),
        )
        print(f"  [GOLD] {g:<32} rows={cnt:,}")
    conn.commit()


def run_dq_checks(conn: sqlite3.Connection) -> None:
    checks = [
        ("silver_patients null PK", "SELECT COUNT(*) FROM silver_patients WHERE patient_id IS NULL", lambda v: v == 0),
        ("silver_patients dup PK", "SELECT COUNT(*) - COUNT(DISTINCT patient_id) FROM silver_patients", lambda v: v == 0),
        ("silver_claims negative amt", "SELECT COUNT(*) FROM silver_claims WHERE CAST(billed_amount AS REAL) < 0 OR CAST(paid_amount AS REAL) < 0", lambda v: v == 0),
        ("gold_revenue non-empty", "SELECT COUNT(*) FROM gold_clinic_revenue_daily", lambda v: v > 0),
        ("gold_patient_summary non-empty", "SELECT COUNT(*) FROM gold_patient_encounter_summary", lambda v: v > 0),
    ]
    failed = []
    for name, sql, pred in checks:
        val = conn.execute(sql).fetchone()[0]
        ok = pred(val)
        print(f"  [DQ] {name:<32} val={val:<5} {'PASS' if ok else 'FAIL'}")
        if not ok:
            failed.append(name)
    if failed:
        raise RuntimeError(f"Data quality failed: {', '.join(failed)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", choices=["initial", "incremental"], required=True)
    args = parser.parse_args()

    if args.batch == "initial" and DB_PATH.exists():
        DB_PATH.unlink()

    conn = sqlite3.connect(DB_PATH)
    ensure_audit(conn)
    run_id = f"mf-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
    print(f"\n=== MedFlow Local Run: {run_id} (batch={args.batch}) ===")
    ingest_bronze_and_silver(conn, args.batch, run_id)
    build_gold(conn, run_id)
    run_dq_checks(conn)
    conn.close()
    print(f"Saved warehouse: {DB_PATH}")


if __name__ == "__main__":
    main()
