"""
Glue BATCH job: vitals_silver_to_gold

Reads the clean vitals in silver and builds 3 Gold summary tables:
  1. gold/vitals_hourly/        one row per patient per hour (avg/min/max vitals)
  2. gold/patient_daily/        one row per patient per day (monitoring coverage)
  3. gold/data_quality_daily/   one row per day (pipeline health from the scorecards)

It also removes duplicates ACROSS micro-batches (by event_id), which the
streaming job can't do per batch. Safe to rerun: each run overwrites Gold.
"""
import sys

from awsglue.context import GlueContext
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
SILVER_VITALS = f"s3://{BUCKET}/silver/vitals/"
SILVER_METRICS = f"s3://{BUCKET}/silver/dq_metrics/vitals/"
GOLD = f"s3://{BUCKET}/gold"
HIGH_HR = 140          # heart-rate threshold used for the "high reading" count


# ---------- 1. READ silver + remove cross-batch duplicates ----------
silver = spark.read.parquet(SILVER_VITALS)
rows_before = silver.count()
vitals = silver.dropDuplicates(["event_id"])
rows_after = vitals.count()
print(f"DEDUP: silver_rows={rows_before}, unique_readings={rows_after}, "
      f"cross_batch_duplicates_removed={rows_before - rows_after}")

vitals = (vitals
          .withColumn("event_date", F.to_date("event_time"))
          .withColumn("event_hour", F.hour("event_time")))


# ---------- 2. GOLD: hourly vitals per patient ----------
hourly = (vitals
          .groupBy("patient_key", "program", "event_date", "event_hour")
          .agg(F.count("*").alias("readings"),
               F.round(F.avg("heart_rate"), 1).alias("avg_heart_rate"),
               F.min("heart_rate").alias("min_heart_rate"),
               F.max("heart_rate").alias("max_heart_rate"),
               F.round(F.avg("spo2"), 1).alias("avg_spo2"),
               F.min("spo2").alias("min_spo2"),
               F.round(F.avg("bp_systolic"), 1).alias("avg_bp_systolic"),
               F.round(F.avg("bp_diastolic"), 1).alias("avg_bp_diastolic"),
               F.sum(F.when(F.col("heart_rate") > HIGH_HR, 1).otherwise(0)).alias("high_hr_readings")))
hourly.write.mode("overwrite").partitionBy("event_date").parquet(f"{GOLD}/vitals_hourly/")


# ---------- 3. GOLD: daily coverage per patient ----------
daily = (vitals
         .groupBy("patient_key", "program", "event_date")
         .agg(F.count("*").alias("readings"),
              F.min("event_time").alias("first_reading_at"),
              F.max("event_time").alias("last_reading_at"),
              F.countDistinct("event_hour").alias("hours_with_data"),
              F.round(F.avg("heart_rate"), 1).alias("avg_heart_rate"),
              F.max("heart_rate").alias("max_heart_rate"),
              F.sum(F.when(F.col("heart_rate") > HIGH_HR, 1).otherwise(0)).alias("high_hr_readings"))
         .withColumn("had_high_hr", F.col("high_hr_readings") > 0))
daily.write.mode("overwrite").partitionBy("event_date").parquet(f"{GOLD}/patient_daily/")


# ---------- 4. GOLD: daily pipeline health (from the streaming scorecards) ----------
metrics = spark.read.parquet(SILVER_METRICS).withColumn("event_date", F.to_date("processed_at"))
dq = (metrics
      .groupBy("event_date")
      .agg(F.count("*").alias("micro_batches"),
           F.sum("rows_in").alias("rows_in"),
           F.sum("rows_clean").alias("rows_clean"),
           F.sum("rows_rejected").alias("rows_rejected"),
           F.sum("duplicates_removed").alias("duplicates_removed_in_stream"))
      .withColumn("reject_rate_pct", F.round(F.col("rows_rejected") * 100 / F.col("rows_in"), 2))
      .withColumn("reconciled", F.col("rows_in") ==
                  F.col("rows_clean") + F.col("rows_rejected") + F.col("duplicates_removed_in_stream")))
unique_per_day = vitals.groupBy("event_date").agg(F.count("*").alias("unique_clean_readings"))
dq = dq.join(unique_per_day, "event_date", "left")
dq.write.mode("overwrite").parquet(f"{GOLD}/data_quality_daily/")

print(f"GOLD: vitals_hourly={hourly.count()}, patient_daily={daily.count()}, data_quality_daily={dq.count()}")
job.commit()
print("JOB FINISHED OK")
