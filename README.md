# Real-Time Remote Patient Monitoring Pipeline (AWS)

A streaming data pipeline for **post-surgery patients recovering at home**. Their home medical devices send vitals (heart rate, blood oxygen, blood pressure) every second. The pipeline ingests the stream, archives the raw data, validates, de-duplicates and masks it, and builds summary tables, with reconciliation at every step and failure alerts.

> Portfolio project. Devices and patients are simulated; the data engineering mirrors how production remote-monitoring platforms are built.

## Architecture

```
Python producer (1,000 simulated devices)
   │  boto3 put_records (partition key = patient_id)
   ▼
Kinesis Data Streams  "healthcare-vitals" (2 shards, 24 h retention)
   ├──▶ Firehose ──▶ S3 bronze/vitals/year=/month=/day=/hour=/   (raw JSON, every 60 s)
   └──▶ Glue Streaming job (60 s micro-batches)
           validate ▶ de-duplicate ▶ mask PHI ▶ reconcile
           ├──▶ S3 silver/vitals/event_date=/          (clean Parquet)
           ├──▶ S3 silver/rejected/vitals/             (bad readings + reason)
           └──▶ S3 silver/dq_metrics/vitals/           (per-batch scorecard)
                    │
                    ▼  Glue batch job (on demand / hourly)
           S3 gold/ vitals_hourly · patient_daily · data_quality_daily
                    │
           Glue Crawlers ▶ Data Catalog (healthcare_db) ▶ Athena SQL

Monitoring: EventBridge (Glue job FAILED/TIMEOUT/ERROR) ▶ SNS ▶ email
```

## Results (test run: 1,000 devices × 60 s)

| Check | Result |
|---|---|
| Events sent / accepted by Kinesis | 61,802 / 61,802 (100%) at ~1,050 events/s |
| Glue streaming reconciliation | 61,802 in = 57,681 clean + 2,419 rejected + 1,702 duplicates ✅ |
| Distinct clean readings (Athena) | **57,656 = producer's expected count** ✅ |
| Cross-batch duplicates found and removed in Gold | 25 |
| Gold coverage | 1,000 patients, 5 care programs, 1 high heart-rate patient flagged |
| Athena query on Gold | ~1 KB scanned, < 1 s |
| Failure alert | Tested with a job that fails on purpose; email received |

## Repository

| Path | What it is |
|---|---|
| `producer/vitals_producer.py` | Simulated home devices. Injects ~7% messy events (missing IDs, impossible values, duplicates) and prints the expected clean count. `--patients N --seconds N --send` |
| `glue/vitals_streaming_to_silver.py` | Glue **Streaming** job: Kinesis → validate, de-duplicate, SHA-256 mask patient IDs → silver Parquet + rejected + scorecard. Fails the batch if reconciliation doesn't balance |
| `glue/vitals_silver_to_gold.py` | Glue **batch** job: cross-batch de-duplication, then 3 Gold summary tables |
| `sql/athena_queries.sql` | Validation and reporting queries |
| `infra/iam/*.json` | Least-privilege inline policies for the Glue role (one bucket, read-only on one stream) |
| `infra/setup_alerts.sh` | EventBridge rule + SNS target + topic policy |
| `infra/teardown.sh` | Deletes hourly-billed resources (Kinesis, Firehose, running streaming job) |

## Data quality rules

| Rule | Outcome |
|---|---|
| Missing `event_id` or `patient_id` | Rejected with reason |
| Missing / unparseable `event_time` | Rejected |
| Heart rate outside 20–250, SpO2 outside 50–100 | Rejected |
| Same `event_id` seen twice | Duplicate removed (per batch in silver, across batches in Gold) |
| Patient ID | Replaced by salted SHA-256 `patient_key` (raw IDs never reach silver) |

## Lessons from debugging

1. **`DATA_SOURCE_NOT_FOUND: kinesis`** – the job type was batch *Spark*; the Kinesis connector only exists for *Spark Streaming* jobs.
2. **100% of rows rejected** – with `inferSchema`, Glue hands each micro-batch over with the JSON packed into one column. Converting through a `DynamicFrame` unpacks it. Fixed, reset the checkpoint and **replayed from Kinesis retention** without resending data.
3. **25 extra rows in silver** – duplicates split across micro-batch boundaries; per-batch `dropDuplicates` can't see them. Handled in Gold; in production use stateful dedup with a watermark or an Iceberg `MERGE`.
4. **Firehose "unable to assume role"** – IAM eventual consistency on a brand-new role; retrying after a minute worked.

## Run it

1. Create the bucket and the Glue role (`infra/iam`), Kinesis `healthcare-vitals` (2 shards) and the Firehose stream to `bronze/vitals/` (newline delimiter on, 60 s buffer).
2. Create the Glue jobs from `glue/` (streaming: Glue 4.0, G.1X × 2, 60-min timeout; Gold: Spark, 2 workers). Replace `<ACCOUNT_ID>` in the stream ARN.
3. Start the streaming job, then `python3 producer/vitals_producer.py --patients 1000 --seconds 60 --send` from CloudShell.
4. Run the Gold job, the crawlers into `healthcare_db`, and the queries in `sql/`.
5. `bash infra/teardown.sh` when done.

**Cost control:** $30 AWS spend limit + budget alerts; streaming resources deleted after each session. Whole project cost a few dollars.

## Tech

AWS Kinesis Data Streams · Amazon Data Firehose · AWS Glue (Streaming + Spark, PySpark) · Amazon S3 · Glue Data Catalog & Crawlers · Amazon Athena · Amazon EventBridge · Amazon SNS · IAM · CloudShell · Python (boto3)
