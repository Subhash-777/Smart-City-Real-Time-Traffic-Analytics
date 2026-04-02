#!/usr/bin/env python3
"""
Phase 4 - Spark Structured Streaming Processor
Pipeline:
  Kafka (traffic_data) → JSON Parse → Cast Features
  → Load PipelineModel → ML Inference → Map Labels → MongoDB
"""

import os
import sys
import pyspark

# ── Always use pip-installed PySpark JARs (avoids SPARK_HOME conflict) ────────
os.environ["SPARK_HOME"]    = os.path.dirname(pyspark.__file__)
os.environ["PYSPARK_PYTHON"] = sys.executable

import yaml
from datetime import datetime,timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.ml import PipelineModel
import pymongo

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from schema_definitions import KAFKA_MESSAGE_SCHEMA, ML_FEATURE_COLS, LABEL_MAP

# ── Load config ────────────────────────────────────────────────────────────────
with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

KAFKA_SERVERS   = cfg["kafka"]["bootstrap_servers"]
KAFKA_TOPIC     = cfg["kafka"]["topic"]
MODEL_PATH      = cfg["paths"]["model_save_path"]
CHECKPOINT_DIR  = cfg["spark"]["checkpoint_dir"]
MONGO_URI       = cfg["mongodb"]["uri"]
MONGO_DB        = cfg["mongodb"]["database"]
MONGO_COL       = cfg["mongodb"]["collection"]

print("=" * 60)
print("  🚦 Smart City — Spark Structured Streaming")
print("=" * 60)

# ── 1. SparkSession with Kafka package ────────────────────────────────────────
print("\n[1/6] Starting SparkSession with Kafka integration...")
spark = (
    SparkSession.builder
    .appName("SmartCityTrafficStreaming")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    )
    .config("spark.driver.memory",             "2g")
    .config("spark.sql.shuffle.partitions",    "4")
    .config("spark.streaming.stopGracefullyOnShutdown", "true")
    .config("spark.ui.port",                   "4040")
    .config("spark.ui.showConsoleProgress",    "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print(f"      ✅ SparkSession started  (Spark {spark.version})")
print(f"      UI available at: http://localhost:4040")

# ── 2. Load saved ML PipelineModel ────────────────────────────────────────────
print(f"\n[2/6] Loading PipelineModel from: {MODEL_PATH}")
model = PipelineModel.load(MODEL_PATH)
print("      ✅ PipelineModel loaded.")
print(f"      Pipeline stages: {[type(s).__name__ for s in model.stages]}")

# ── 3. Read stream from Kafka ─────────────────────────────────────────────────
print(f"\n[3/6] Subscribing to Kafka topic: {KAFKA_TOPIC}")
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe",               KAFKA_TOPIC)
    .option("startingOffsets",         "latest")      # only new messages
    .option("failOnDataLoss",          "false")        # tolerate topic gaps
    .option("maxOffsetsPerTrigger",    500)            # max 500 msgs per batch
    .load()
)
print("      ✅ Kafka stream connected.")

# ── 4. Parse JSON from Kafka binary value ─────────────────────────────────────
print("\n[4/6] Setting up JSON parsing and feature pipeline...")

parsed_stream = (
    raw_stream
    # Kafka delivers value as binary — cast to string first
    .select(F.from_json(
        F.col("value").cast("string"),
        KAFKA_MESSAGE_SCHEMA
    ).alias("data"))
    .select("data.*")
    # Drop rows where core fields are null (corrupt messages)
    .filter(
        F.col("location_id").isNotNull() &
        F.col("vehicle_count").isNotNull() &
        F.col("avg_speed").isNotNull()
    )
)

# Cast all ML feature columns to DoubleType (required by VectorAssembler)
for col_name in ML_FEATURE_COLS:
    parsed_stream = parsed_stream.withColumn(
        col_name, F.col(col_name).cast(DoubleType())
    )

print("      ✅ Stream parser ready.")
print(f"      Parsing {len(ML_FEATURE_COLS)} feature columns.")

# ── 5. Define foreachBatch processing function ────────────────────────────────
print("\n[5/6] Registering foreachBatch processor...")

# MongoDB client (created once per Python process, reused across batches)
_mongo_client = None

def get_mongo_collection():
    """Returns MongoDB collection, creating client lazily."""
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    return _mongo_client[MONGO_DB][MONGO_COL]


def process_batch(batch_df, batch_id: int):
    """
    Called by Spark for every micro-batch.
    Steps:
      1. Skip empty batches
      2. Run ML inference (model.transform)
      3. Map integer prediction → congestion label string
      4. Write results to MongoDB
    """
    row_count = batch_df.count()
    if row_count == 0:
        return

    batch_start = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"\n  ── Batch {batch_id:04d} [{batch_start}] | {row_count} records ──")

    # ── ML Inference ────────────────────────────────────────────────────
    predictions_df = model.transform(batch_df)

    # Map prediction integer to label string using a Spark UDF
    label_udf = F.udf(lambda p: LABEL_MAP.get(int(p), "Unknown"))
    predictions_df = predictions_df.withColumn(
        "congestion_label",
        label_udf(F.col("prediction"))
    )

    # Add server-side processing timestamp
    predictions_df = predictions_df.withColumn(
        "processed_at",
        F.lit(datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    )

    # Select only the columns we want to store in MongoDB
    output_df = predictions_df.select(
        "location_id",
        "zone",
        "timestamp",
        "vehicle_count",
        "avg_speed",
        "hour_of_day",
        "day_of_week",
        "is_weekend",
        "is_holiday",
        "temperature",
        "rain_mm",
        "weather_main",
        "congestion_label",
        F.col("prediction").cast(IntegerType()).alias("prediction_int"),
        "processed_at",
    )

    # ── Write to MongoDB ─────────────────────────────────────────────────
    INT_FIELDS = {"vehicle_count", "hour_of_day", "day_of_week","month", "is_weekend", "is_holiday", "clouds_pct", "prediction_int"}

    def cast_types(row_dict):
        for field in INT_FIELDS:
            if field in row_dict and row_dict[field] is not None:
                row_dict[field] = int(row_dict[field])
        return row_dict

    records = [cast_types(row.asDict()) for row in output_df.collect()]


    if records:
        try:
            col = get_mongo_collection()
            col.insert_many(records, ordered=False)

            # Console summary per batch
            label_counts = {}
            for r in records:
                lbl = r.get("congestion_label", "?")
                label_counts[lbl] = label_counts.get(lbl, 0) + 1

            summary = "  ".join(
                [f"{k}:{v}" for k, v in sorted(label_counts.items())]
            )
            print(f"  ✅ Written {len(records)} docs → MongoDB")
            print(f"     Labels  → {summary}")

            # Show a sample prediction row
            sample = records[0]
            print(
                f"     Sample  → [{sample['location_id']}] "
                f"vol={sample['vehicle_count']} "
                f"spd={sample['avg_speed']} km/h "
                f"→ 🚦 {sample['congestion_label']}"
            )
        except Exception as e:
            print(f"  ❌ MongoDB write error: {e}")


print("      ✅ foreachBatch processor registered.")

# ── 6. Start the streaming query ──────────────────────────────────────────────
print(f"\n[6/6] Starting streaming query...")
print(f"      Checkpoint dir : {CHECKPOINT_DIR}")
print(f"      MongoDB sink   : {MONGO_URI}/{MONGO_DB}/{MONGO_COL}")
print(f"      Trigger        : processingTime 5 seconds")
print("\n" + "=" * 60)
print("  ⚡ Stream is LIVE — waiting for Kafka messages...")
print("  Open http://localhost:4040 to see Spark Streaming UI")
print("  Press Ctrl+C to stop gracefully.")
print("=" * 60)

query = (
    parsed_stream.writeStream
    .outputMode("append")
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime="5 seconds")   # process a batch every 5s
    .start()
)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\n\n  🛑 Stopping stream gracefully...")
    query.stop()
    if _mongo_client:
        _mongo_client.close()
    spark.stop()
    print("  ✅ Stream stopped. All resources released.")
    print("=" * 60)
