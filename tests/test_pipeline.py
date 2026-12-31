"""Unit & integration tests for MedFlow Lakehouse local warehouse."""

import sqlite3
import unittest
from pathlib import Path

DB_PATH = Path(__file__).resolve().parents[1] / "local" / "medflow_local.db"


class TestMedFlowWarehouse(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not DB_PATH.exists():
            raise RuntimeError("Run local/run_local_pipeline.py first.")
        cls.conn = sqlite3.connect(DB_PATH)

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()

    def test_silver_counts_after_incremental(self):
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM silver_clinics").fetchone()[0], 20)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM silver_physicians").fetchone()[0], 100)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM silver_patients").fetchone()[0], 1003)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM silver_encounters").fetchone()[0], 3120)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM silver_claims").fetchone()[0], 3120)

    def test_patient_merge_updated_city(self):
        city = self.conn.execute(
            "SELECT city FROM silver_patients WHERE patient_id = '1'"
        ).fetchone()[0]
        self.assertEqual(city, "Bengaluru")

    def test_claim_merge_updated_status(self):
        row = self.conn.execute(
            "SELECT claim_status, CAST(paid_amount AS REAL) FROM silver_claims WHERE claim_id = '1'"
        ).fetchone()
        self.assertEqual(row[0], "PAID")
        self.assertEqual(row[1], 4800.0)

    def test_gold_tables_non_empty(self):
        for tbl in ("gold_clinic_revenue_daily", "gold_patient_encounter_summary", "gold_physician_utilization"):
            cnt = self.conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            self.assertGreater(cnt, 0, f"{tbl} should not be empty")

    def test_no_negative_billing(self):
        bad = self.conn.execute(
            "SELECT COUNT(*) FROM silver_claims WHERE CAST(billed_amount AS REAL) < 0 OR CAST(paid_amount AS REAL) < 0"
        ).fetchone()[0]
        self.assertEqual(bad, 0)


if __name__ == "__main__":
    unittest.main()
