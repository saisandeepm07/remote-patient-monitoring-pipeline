"""
Glue STREAMING job: vitals_streaming_to_silver

Reads live vitals events from the Kinesis stream "healthcare-vitals",
and every 60 seconds (one micro-batch) it:
  1. validates each reading   -> bad ones go to silver/rejected/vitals/ WITH a reason
  2. removes duplicates       -> same event_id kept only once
  3. masks the patient id     -> one-way hash (HIPAA-style)
  4. writes clean Parquet     -> silver/vitals/event_date=YYYY-MM-DD/
  5. writes a scorecard       -> silver/dq_metrics/vitals/  (rows in / clean / rejected / duplicates)
"""
import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

BUCKET = "sandeep-healthcare-platform"
STREAM_ARN = "arn:aws:kinesis:us-east-2:<ACCOUNT_ID>:stream/healthcare-vitals"
SILVER = f"s3://{BUCKET}/silver/vitals/"
REJECTED = f"s3://{BUCKET}/silver/rejected/vitals/"
METRICS = f"s3://{BUCKET}/silver/dq_metrics/vitals/"
CHECKPOINT = f"s3://{BUCKET}/checkpoints/vitals_streaming/"   # remembers where we stopped
SALT = "healthcare-demo-salt"                                  # in real life: from Secrets Manager


# ---------- 1. READ the live stream from Kinesis ----------
stream_df = glue_context.create_data_frame.from_options(
    connection_type="kinesis",
    connection_options={
        "streamARN": STREAM_ARN,
        "startingPosition": "TRIM_HORIZON",   # first run: read everything still in the stream
        "classification": "json",
        "inferSchema": "true",
    },
    transformation_ctx="vitals_source",
)

EXPECTED_COLS = ["event_id", "event_type", "patient_id", "program", "heart_rate",
                 "spo2", "bp_systolic", "bp_diastolic", "event_time"]


def standardize(df):
    """Make sure every expected column exists and has the right type."""
    for c in EXPECTED_COLS:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    return df.select(
        F.col("event_id").cast("string").alias("event_id"),
        F.col("patient_id").cast("string").alias("patient_id"),
        F.col("program").cast("string").alias("program"),
        F.col("heart_rate").cast("int").alias("heart_rate"),
        F.col("spo2").cast("int").alias("spo2"),
        F.col("bp_systolic").cast("int").alias("bp_systolic"),
        F.col("bp_diastolic").cast("int").alias("bp_diastolic"),
        F.to_timestamp("event_time").alias("event_time"),
    )


def reject_reason():
    """Rule checks, in order. Returns the first problem found, or null if the reading is good."""
    return (
        F.when(F.col("event_id").isNull(), "missing_event_id")
        .when(F.col("patient_id").isNull() | (F.trim(F.col("patient_id")) == ""), "missing_patient_id")
        .when(F.col("event_time").isNull(), "invalid_event_time")
        .when(F.col("heart_rate").isNull() | ~F.col("heart_rate").between(20, 250), "invalid_heart_rate")
        .when(F.col("spo2").isNull() | ~F.col("spo2").between(50, 100), "invalid_spo2")
        .otherwise(None)
    )


# ---------- 2. PROCESS each 60-second micro-batch ----------
def process_batch(batch_df, batch_id):
    rows_in = batch_df.count()
    if rows_in == 0:
        return

    # With inferSchema, Glue packs each record into one hidden column.
    # Converting through a DynamicFrame unpacks the JSON into real columns.
    batch_df = DynamicFrame.fromDF(batch_df, glue_context, "from_kinesis").toDF()

    df = standardize(batch_df).withColumn("reject_reason", reject_reason()).cache()

    bad = df.filter(F.col("reject_reason").isNotNull())
    good_all = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    good = good_all.dropDuplicates(["event_id"])                     # remove duplicates

    bad_n, good_all_n, good_n = bad.count(), good_all.count(), good.count()
    dup_n = good_all_n - good_n

    # Reconciliation: every row is clean, rejected, or a removed duplicate
    print(f"BATCH {batch_id}: rows_in={rows_in}, clean={good_n}, rejected={bad_n}, duplicates={dup_n}")
    if rows_in != good_n + bad_n + dup_n:
        raise Exception(f"Reconciliation FAILED in batch {batch_id}")

    # Mask PHI: replace patient_id with a one-way hash
    clean = (good
             .withColumn("patient_key", F.sha2(F.concat(F.col("patient_id"), F.lit(SALT)), 256))
             .drop("patient_id")
             .withColumn("event_date", F.to_date("event_time"))
             .withColumn("processed_at", F.current_timestamp()))
    clean.write.mode("append").partitionBy("event_date").parquet(SILVER)

    # Rejected rows are masked too, so no PHI leaks anywhere in silver
    (bad.withColumn("patient_key", F.sha2(F.concat(F.coalesce("patient_id", F.lit("")), F.lit(SALT)), 256))
        .drop("patient_id")
        .withColumn("processed_at", F.current_timestamp())
        .write.mode("append").parquet(REJECTED))

    reasons = ", ".join(f"{r['reject_reason']}={r['count']}"
                        for r in bad.groupBy("reject_reason").count().collect())
    (spark.createDataFrame(
        [(int(batch_id), rows_in, good_n, bad_n, dup_n, reasons)],
        "batch_id long, rows_in long, rows_clean long, rows_rejected long, duplicates_removed long, reject_breakdown string")
        .withColumn("processed_at", F.current_timestamp())
        .write.mode("append").parquet(METRICS))

    df.unpersist()


# ---------- 3. RUN forever, one micro-batch every 60 seconds ----------
glue_context.forEachBatch(
    frame=stream_df,
    batch_function=process_batch,
    options={"windowSize": "60 seconds", "checkpointLocation": CHECKPOINT},
)
job.commit()
