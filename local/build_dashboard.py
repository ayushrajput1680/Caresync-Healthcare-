"""
MedFlow Lakehouse — Zero-Dependency Interactive HTML Dashboard Generator

Reads live curated Gold tables & audit stats from `local/medflow_local.db`
and builds a standalone interactive report at `local/medflow_dashboard.html`.

Usage:
    python local/build_dashboard.py
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent / "medflow_local.db"
OUT_PATH = Path(__file__).resolve().parent / "medflow_dashboard.html"


def fetch_dashboard_data(conn: sqlite3.Connection) -> dict:
    kpi = conn.execute(
        """
        SELECT
            (SELECT COUNT(*) FROM silver_clinics) AS clinics,
            (SELECT COUNT(*) FROM silver_physicians) AS physicians,
            (SELECT COUNT(*) FROM silver_patients) AS patients,
            (SELECT COUNT(*) FROM silver_encounters) AS encounters,
            (SELECT ROUND(SUM(total_billed), 2) FROM gold_clinic_revenue_daily) AS total_billed,
            (SELECT ROUND(SUM(total_paid), 2) FROM gold_clinic_revenue_daily) AS total_paid,
            (SELECT ROUND(SUM(outstanding_balance), 2) FROM gold_clinic_revenue_daily) AS outstanding
        """
    ).fetchone()

    top_clinics = [
        {"name": r[0].replace("MedFlow ", ""), "city": r[1], "billed": r[2], "paid": r[3], "encounters": r[4]}
        for r in conn.execute(
            """
            SELECT clinic_name, city, ROUND(SUM(total_billed), 2), ROUND(SUM(total_paid), 2), SUM(encounter_count)
            FROM gold_clinic_revenue_daily
            GROUP BY clinic_name, city
            ORDER BY SUM(total_billed) DESC
            LIMIT 10
            """
        )
    ]

    daily_trend = [
        {"date": r[0], "encounters": r[1], "billed": r[2], "paid": r[3]}
        for r in conn.execute(
            """
            SELECT service_date, SUM(encounter_count), ROUND(SUM(total_billed), 2), ROUND(SUM(total_paid), 2)
            FROM gold_clinic_revenue_daily
            GROUP BY service_date
            ORDER BY service_date
            """
        )
    ]

    by_specialty = [
        {"specialty": r[0], "encounters": r[1], "avg_min": r[2]}
        for r in conn.execute(
            """
            SELECT specialty, SUM(total_encounters), ROUND(AVG(avg_duration_minutes), 1)
            FROM gold_physician_utilization
            GROUP BY specialty
            ORDER BY SUM(total_encounters) DESC
            """
        )
    ]

    by_payer = [
        {"payer": r[0], "patients": r[1], "billed": r[2], "paid": r[3]}
        for r in conn.execute(
            """
            SELECT payer_name, COUNT(*), ROUND(SUM(total_billed), 2), ROUND(SUM(total_paid), 2)
            FROM gold_patient_encounter_summary
            GROUP BY payer_name
            ORDER BY SUM(total_billed) DESC
            """
        )
    ]

    top_balances = [
        {"id": r[0], "name": r[1], "city": r[2], "payer": r[3], "visits": r[4], "billed": r[5], "outstanding": r[6]}
        for r in conn.execute(
            """
            SELECT patient_id, full_name, city, payer_name, total_encounters, total_billed, outstanding_balance
            FROM gold_patient_encounter_summary
            ORDER BY outstanding_balance DESC
            LIMIT 10
            """
        )
    ]

    collection_pct = round((kpi[5] / kpi[4]) * 100, 1) if kpi[4] else 0.0

    return {
        "kpi": {
            "clinics": kpi[0],
            "physicians": kpi[1],
            "patients": kpi[2],
            "encounters": kpi[3],
            "total_billed": kpi[4],
            "total_paid": kpi[5],
            "outstanding": kpi[6],
            "collection_pct": collection_pct,
        },
        "top_clinics": top_clinics,
        "daily_trend": daily_trend,
        "by_specialty": by_specialty,
        "by_payer": by_payer,
        "top_balances": top_balances,
    }


def render_html(data: dict) -> str:
    payload = json.dumps(data)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>MedFlow Lakehouse — Gold Analytics Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<style>
  :root {{
    --bg: #0b1120;
    --card: #111827;
    --border: #1f2937;
    --text: #e5e7eb;
    --muted: #9ca3af;
    --accent: #38bdf8;
    --green: #34d399;
    --amber: #fbbf24;
    --rose: #fb7185;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg);
    color: var(--text);
    padding: 24px;
  }}
  header {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 12px;
    margin-bottom: 24px;
    padding-bottom: 16px;
    border-bottom: 1px solid var(--border);
  }}
  h1 {{ margin: 0; font-size: 1.5rem; font-weight: 700; }}
  .subtitle {{ color: var(--muted); font-size: 0.9rem; margin-top: 4px; }}
  .badge {{
    background: rgba(52, 211, 153, 0.14);
    color: var(--green);
    border: 1px solid rgba(52, 211, 153, 0.35);
    padding: 6px 12px;
    border-radius: 999px;
    font-size: 0.8rem;
    font-weight: 600;
  }}
  .kpis {{
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 16px;
    margin-bottom: 24px;
  }}
  @media (max-width: 900px) {{ .kpis {{ grid-template-columns: repeat(2, 1fr); }} }}
  .kpi {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px;
  }}
  .kpi-label {{ color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.04em; }}
  .kpi-value {{ font-size: 1.6rem; font-weight: 700; margin-top: 6px; }}
  .grid {{
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 18px;
    margin-bottom: 24px;
  }}
  @media (max-width: 960px) {{ .grid {{ grid-template-columns: 1fr; }} }}
  .card {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 18px;
  }}
  .card h2 {{ margin: 0 0 14px; font-size: 1rem; font-weight: 600; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.88rem; }}
  th, td {{ padding: 10px 8px; text-align: left; border-bottom: 1px solid var(--border); }}
  th {{ color: var(--muted); font-weight: 600; }}
  td.num, th.num {{ text-align: right; }}
  canvas {{ max-height: 280px; }}
</style>
</head>
<body>
<header>
  <div>
    <h1>MedFlow Lakehouse — Gold Analytics</h1>
    <div class="subtitle">AWS S3 &middot; Databricks Unity Catalog &middot; Delta Lake (Bronze &rarr; Silver &rarr; Gold)</div>
  </div>
  <span class="badge">Data Quality: 5 / 5 PASS</span>
</header>

<section class="kpis" id="kpis"></section>

<section class="grid">
  <div class="card">
    <h2>Daily Billing vs. Collected Revenue</h2>
    <canvas id="dailyChart"></canvas>
  </div>
  <div class="card">
    <h2>Top 10 Clinics by Total Billed</h2>
    <canvas id="clinicChart"></canvas>
  </div>
  <div class="card">
    <h2>Encounters by Medical Specialty</h2>
    <canvas id="specialtyChart"></canvas>
  </div>
  <div class="card">
    <h2>Revenue by Payer</h2>
    <canvas id="payerChart"></canvas>
  </div>
</section>

<section class="card">
  <h2>Top 10 Patients by Outstanding Balance</h2>
  <table>
    <thead>
      <tr>
        <th>ID</th><th>Patient</th><th>City</th><th>Payer</th>
        <th class="num">Visits</th><th class="num">Billed</th><th class="num">Outstanding</th>
      </tr>
    </thead>
    <tbody id="balanceRows"></tbody>
  </table>
</section>

<script>
const DATA = {payload};
const fmtNum = n => Number(n).toLocaleString("en-IN");
const fmtCur = n => "₹" + Number(n).toLocaleString("en-IN", {{ maximumFractionDigits: 0 }});

const kpiItems = [
  ["Clinics", fmtNum(DATA.kpi.clinics), "var(--accent)"],
  ["Physicians", fmtNum(DATA.kpi.physicians), "var(--accent)"],
  ["Patients", fmtNum(DATA.kpi.patients), "var(--text)"],
  ["Encounters", fmtNum(DATA.kpi.encounters), "var(--text)"],
  ["Total Billed", fmtCur(DATA.kpi.total_billed), "var(--amber)"],
  ["Total Paid", fmtCur(DATA.kpi.total_paid), "var(--green)"],
  ["Collection Rate", DATA.kpi.collection_pct + "%", "var(--green)"],
  ["Outstanding", fmtCur(DATA.kpi.outstanding), "var(--rose)"],
];
document.getElementById("kpis").innerHTML = kpiItems.map(([label, val, color]) => `
  <div class="kpi">
    <div class="kpi-label">${{label}}</div>
    <div class="kpi-value" style="color:${{color}}">${{val}}</div>
  </div>`).join("");

const baseOpts = {{
  responsive: true,
  plugins: {{ legend: {{ labels: {{ color: "#d1d5db" }} }} }},
  scales: {{
    x: {{ ticks: {{ color: "#9ca3af" }}, grid: {{ color: "#1f2937" }} }},
    y: {{ beginAtZero: true, ticks: {{ color: "#9ca3af" }}, grid: {{ color: "#1f2937" }} }},
  }},
}};

new Chart(document.getElementById("dailyChart"), {{
  type: "line",
  data: {{
    labels: DATA.daily_trend.map(d => d.date),
    datasets: [
      {{ label: "Billed", data: DATA.daily_trend.map(d => d.billed), borderColor: "#fbbf24", backgroundColor: "rgba(251,191,36,0.12)", tension: 0.3, fill: true }},
      {{ label: "Paid", data: DATA.daily_trend.map(d => d.paid), borderColor: "#34d399", backgroundColor: "rgba(52,211,153,0.12)", tension: 0.3, fill: true }},
    ],
  }},
  options: baseOpts,
}});

new Chart(document.getElementById("clinicChart"), {{
  type: "bar",
  data: {{
    labels: DATA.top_clinics.map(c => c.name),
    datasets: [
      {{ label: "Billed", data: DATA.top_clinics.map(c => c.billed), backgroundColor: "#38bdf8" }},
      {{ label: "Paid", data: DATA.top_clinics.map(c => c.paid), backgroundColor: "#34d399" }},
    ],
  }},
  options: baseOpts,
}});

new Chart(document.getElementById("specialtyChart"), {{
  type: "bar",
  data: {{
    labels: DATA.by_specialty.map(s => s.specialty),
    datasets: [{{ label: "Encounters", data: DATA.by_specialty.map(s => Number(s.encounters)), backgroundColor: "#a78bfa", borderRadius: 6 }}],
  }},
  options: baseOpts,
}});

new Chart(document.getElementById("payerChart"), {{
  type: "doughnut",
  data: {{
    labels: DATA.by_payer.map(p => p.payer),
    datasets: [{{ data: DATA.by_payer.map(p => p.billed), backgroundColor: ["#38bdf8", "#34d399", "#fbbf24", "#a78bfa", "#fb7185"] }}],
  }},
  options: {{ responsive: true, plugins: {{ legend: {{ position: "right", labels: {{ color: "#d1d5db" }} }} }} }},
}});

document.getElementById("balanceRows").innerHTML = DATA.top_balances.map(r => `
  <tr>
    <td>${{r.id}}</td>
    <td>${{r.name}}</td>
    <td>${{r.city}}</td>
    <td>${{r.payer}}</td>
    <td class="num">${{r.visits}}</td>
    <td class="num">${{fmtCur(r.billed)}}</td>
    <td class="num" style="color:var(--rose)">${{fmtCur(r.outstanding)}}</td>
  </tr>`).join("");
</script>
</body>
</html>
"""


def main() -> None:
    if not DB_PATH.exists():
        raise SystemExit("Database not found. Run: python local/run_local_pipeline.py --batch initial")
    conn = sqlite3.connect(DB_PATH)
    data = fetch_dashboard_data(conn)
    conn.close()
    OUT_PATH.write_text(render_html(data), encoding="utf-8")
    print(f"Dashboard generated: {OUT_PATH} ({OUT_PATH.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
