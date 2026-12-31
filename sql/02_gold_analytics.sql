-- MedFlow Lakehouse — Gold KPI & Analytics Queries (Databricks SQL)
USE CATALOG medflow;
USE SCHEMA gold;

-- 1. Top clinics by total revenue & collection rate
SELECT
    clinic_name,
    city,
    SUM(encounter_count)                                                     AS total_encounters,
    ROUND(SUM(total_billed), 2)                                              AS total_billed,
    ROUND(SUM(total_paid), 2)                                                AS total_paid,
    ROUND(SUM(total_paid) * 100.0 / NULLIF(SUM(total_billed), 0), 2)         AS collection_rate_pct
FROM clinic_revenue_daily
GROUP BY clinic_name, city
ORDER BY total_billed DESC;

-- 2. Physician workload & utilization
SELECT
    physician_name,
    specialty,
    clinic_name,
    total_encounters,
    unique_patients,
    avg_duration_minutes
FROM physician_utilization
ORDER BY total_encounters DESC
LIMIT 20;

-- 3. Patients with highest unpaid balances
SELECT
    patient_id,
    full_name,
    payer_name,
    total_encounters,
    total_billed,
    total_paid,
    outstanding_balance
FROM patient_encounter_summary
ORDER BY outstanding_balance DESC
LIMIT 25;
