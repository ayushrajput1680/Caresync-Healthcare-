"""
MedFlow Lakehouse — Local Real-Time Micro-Batch Streaming Simulator

Simulates continuous healthcare encounter events arriving as micro-batch CSV files
into `data/stream_landing/encounters/`, tracks processed files in a checkpoint table
(`ops_stream_checkpoint`), appends new rows to `bronze_encounters_stream` &
`silver_encounters`, and prints live throughput stats.

Usage:
    python local/stream_simulator.py --batches 3 --events-per-batch 15 --interval 1.0
"""

from __future__ import annotations

import argparse
import csv
import random
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LANDING_DIR = ROOT / "data" / "stream_landing" / "encounters"
DB_PATH = Path(__file__).resolve().parent / "medflow_local.db"
VISIT_TYPES = ["OPD", "Follow-Up", "Emergency", "Telehealth", "Preventive"]


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def init_stream_tables(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS ops_stream_checkpoint (
            file_name    TEXT PRIMARY KEY,
            rows_loaded  INTEGER,
            processed_at TEXT
        );

        CREATE TABLE IF NOT EXISTS bronze_encounters_stream (
            encounter_id     TEXT,
            patient_id       TEXT,
            physician_id     TEXT,
            clinic_id        TEXT,
            visit_type       TEXT,
            encounter_ts     TEXT,
            duration_minutes TEXT,
            diagnosis_code   TEXT,
            _source_file     TEXT,
            _ingested_at     TEXT
        );
        """
    )
    conn.commit()


def next_encounter_id(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(CAST(encounter_id AS INTEGER)), 3000) FROM silver_encounters"
    ).fetchone()
    return int(row[0]) + 1


def produce_micro_batch(batch_idx: int, start_id: int, count: int, rng: random.Random) -> Path:
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    out_file = LANDING_DIR / f"encounters_stream_b{batch_idx}_{ts_tag}.csv"
    fieldnames = [
        "encounter_id", "patient_id", "physician_id", "clinic_id",
        "visit_type", "encounter_ts", "duration_minutes", "diagnosis_code",
    ]
    with out_file.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for i in range(count):
            writer.writerow({
                "encounter_id": start_id + i,
                "patient_id": rng.randint(1, 1003),
                "physician_id": rng.randint(1, 100),
                "clinic_id": rng.randint(1, 20),
                "visit_type": rng.choice(VISIT_TYPES),
                "encounter_ts": utc_now(),
                "duration_minutes": rng.choice([15, 20, 30, 45]),
                "diagnosis_code": f"ICD-{rng.randint(100, 999)}",
            })
    return out_file


def consume_new_files(conn: sqlite3.Connection) -> tuple[int, int]:
    processed_files = {
        r[0] for r in conn.execute("SELECT file_name FROM ops_stream_checkpoint").fetchall()
    }
    files_ingested = 0
    rows_ingested = 0
    now = utc_now()

    for csv_path in sorted(LANDING_DIR.glob("*.csv")):
        if csv_path.name in processed_files:
            continue
        with csv_path.open("r", encoding="utf-8", newline="") as f:
            rows = list(csv.reader(f))[1:]
        if not rows:
            continue

        conn.executemany(
            "INSERT INTO bronze_encounters_stream VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [tuple(r) + (csv_path.name, now) for r in rows],
        )
        conn.executemany(
            "INSERT OR IGNORE INTO silver_encounters VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [tuple(r) + (now,) for r in rows],
        )
        conn.execute(
            "INSERT INTO ops_stream_checkpoint VALUES (?, ?, ?)",
            (csv_path.name, len(rows), now),
        )
        files_ingested += 1
        rows_ingested += len(rows)

    conn.commit()
    return files_ingested, rows_ingested


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate real-time encounter streaming locally.")
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--events-per-batch", type=int, default=15)
    parser.add_argument("--interval", type=float, default=0.5)
    args = parser.parse_args()

    if not DB_PATH.exists():
        raise SystemExit("Database not found. Run: python local/run_local_pipeline.py --batch initial")

    conn = sqlite3.connect(DB_PATH)
    init_stream_tables(conn)
    rng = random.Random()

    print(f"=== MedFlow Live Stream Simulator ({args.batches} micro-batches x {args.events_per_batch} events) ===")
    total_events = 0
    for b in range(1, args.batches + 1):
        eid = next_encounter_id(conn)
        fpath = produce_micro_batch(b, eid, args.events_per_batch, rng)
        f_cnt, r_cnt = consume_new_files(conn)
        total_events += r_cnt
        silver_total = conn.execute("SELECT COUNT(*) FROM silver_encounters").fetchone()[0]
        print(
            f"  [STREAM b{b}] produced={fpath.name} | ingested={r_cnt} rows ({f_cnt} file) | "
            f"silver_encounters={silver_total:,}"
        )
        if b < args.batches:
            time.sleep(args.interval)

    stream_total = conn.execute("SELECT COUNT(*) FROM bronze_encounters_stream").fetchone()[0]
    ckpt_total = conn.execute("SELECT COUNT(*) FROM ops_stream_checkpoint").fetchone()[0]
    print(f"Stream complete: +{total_events} events | bronze_encounters_stream={stream_total:,} | checkpoints={ckpt_total}")
    conn.close()


if __name__ == "__main__":
    main()
