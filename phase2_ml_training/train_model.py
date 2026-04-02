#!/usr/bin/env python3
"""
Phase 2 - Step 2: Spark ML Model Training
Trains a Random Forest Classifier using Spark MLlib on the
processed traffic dataset and saves the Pipeline model to disk.
"""

import yaml
import os, pyspark
# Always use PySpark's own bundled JARs — avoids SPARK_HOME conflicts
os.environ['SPARK_HOME'] = os.path.dirname(pyspark.__file__)
os.environ['PYSPARK_PYTHON'] = os.sys.executable
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (DoubleType, IntegerType)
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator

# ── Load config ───────────────────────────────────────────────
with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

PROC_PATH   = cfg["paths"]["processed_data"]
MODEL_PATH  = cfg["paths"]["model_save_path"]

print("=" * 55)
print("  Smart City Traffic — Spark ML Training")
print("=" * 55)

# ── 1. Start SparkSession ─────────────────────────────────────
print("\n[1/7] Starting SparkSession (local mode)...")
spark = SparkSession.builder \
    .appName("TrafficCongestionTraining") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("      SparkSession started.")

# ── 2. Load processed CSV ─────────────────────────────────────
print(f"\n[2/7] Loading processed data from: {PROC_PATH}")
df = spark.read.csv(PROC_PATH, header=True, inferSchema=True)
df = df.na.drop()
print(f"      Total rows: {df.count()}")
df.printSchema()

# ── 3. Cast types explicitly ──────────────────────────────────
print("\n[3/7] Casting column types...")
NUMERIC_COLS = [
    "vehicle_count", "avg_speed", "hour_of_day", "day_of_week",
    "month", "is_weekend", "is_holiday", "temperature",
    "rain_mm", "snow_mm", "clouds_pct"
]
for c in NUMERIC_COLS:
    df = df.withColumn(c, col(c).cast(DoubleType()))
df = df.withColumn("label", col("congestion_label").cast(DoubleType()))

# ── 4. Train/Test Split ───────────────────────────────────────
print("\n[4/7] Splitting into train (80%) and test (20%)...")
train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
print(f"      Train rows : {train_df.count()}")
print(f"      Test rows  : {test_df.count()}")

# ── 5. Build Spark ML Pipeline ────────────────────────────────
print("\n[5/7] Building ML Pipeline...")

# 5a. Assemble all features into a single vector
assembler = VectorAssembler(
    inputCols=NUMERIC_COLS,
    outputCol="raw_features"
)

# 5b. Normalize with StandardScaler
scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="features",
    withStd=True,
    withMean=True
)

# 5c. Random Forest Classifier
# numTrees=100 for robustness, maxDepth=10 for capturing non-linear patterns
rf = RandomForestClassifier(
    featuresCol="features",
    labelCol="label",
    numTrees=100,
    maxDepth=10,
    minInstancesPerNode=5,
    seed=42,
    predictionCol="prediction",
    probabilityCol="probability"
)

pipeline = Pipeline(stages=[assembler, scaler, rf])
print("      Pipeline stages: VectorAssembler → StandardScaler → RandomForestClassifier")
print(f"      Features ({len(NUMERIC_COLS)}): {NUMERIC_COLS}")

# ── 6. Train the model ────────────────────────────────────────
print("\n[6/7] Training model (this takes 2-5 minutes)...")
import time
start = time.time()
model = pipeline.fit(train_df)
elapsed = time.time() - start
print(f"      ✅ Training complete in {elapsed:.1f}s")

# Quick training accuracy
train_preds = model.transform(train_df)
evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="accuracy"
)
train_acc = evaluator.evaluate(train_preds)
print(f"      Training Accuracy: {train_acc:.4f} ({train_acc*100:.2f}%)")

# ── 7. Save the Pipeline Model ────────────────────────────────
print(f"\n[7/7] Saving model to: {MODEL_PATH}")
import shutil
if os.path.exists(MODEL_PATH):
    shutil.rmtree(MODEL_PATH)
    print("      (Removed existing model directory)")

model.save(MODEL_PATH)
print(f"      ✅ Model saved at: {MODEL_PATH}")

# Save test data for evaluate_model.py
TEST_PATH = "data/processed/test_data.parquet"
test_df.write.mode("overwrite").parquet(TEST_PATH)
print(f"      ✅ Test data saved at: {TEST_PATH}")

spark.stop()
print("\n✅ Model training complete! Run evaluate_model.py to see metrics.")
print("=" * 55)
