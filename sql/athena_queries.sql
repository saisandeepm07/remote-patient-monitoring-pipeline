-- Athena queries used to validate the pipeline (database: healthcare_db)

-- 1. Reconciliation against the producer's answer key (expected 57,656)
SELECT COUNT(*)                 AS total_rows,         -- 57,681 (includes 25 cross-batch duplicates)
       COUNT(DISTINCT event_id) AS distinct_readings   -- 57,656 = expected
FROM vitals;

-- 2. Pipeline health (one row per day, built by the Gold job)
SELECT * FROM data_quality_daily;
-- rows_in 61,802 | rows_clean 57,681 | rows_rejected 2,419 | duplicates_removed 1,702 | reconciled = true

-- 3. Coverage by care program
SELECT program,
       COUNT(*)      AS patients,
       SUM(readings) AS readings,
       SUM(CASE WHEN had_high_hr THEN 1 ELSE 0 END) AS patients_with_high_hr
FROM patient_daily
GROUP BY program
ORDER BY patients DESC;
-- 1,000 patients, 57,656 readings, 1 patient with high heart rate

-- 4. Hours with a high heart-rate reading
SELECT program, event_date, event_hour, readings, avg_heart_rate, max_heart_rate, high_hr_readings
FROM vitals_hourly
WHERE high_hr_readings > 0;
