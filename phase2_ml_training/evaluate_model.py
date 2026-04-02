#!/usr/bin/env python3
"""
Phase 2 - Step 3: Model Evaluation
Loads the saved Spark ML PipelineModel, runs predictions
on the test set, and prints accuracy, F1, and confusion matrix.
"""

import yaml
import os, pyspark
# Always use PySpark's own bundled JARs — avoids SPARK_HOME conflicts
os.environ['SPARK_HOME'] = os.path.dirname(pyspark.__file__)
os.environ['PYSPARK_PYTHON'] = os.sys.executable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# ── Load config ───────────────────────────────────────────────
with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

MODEL_PATH = cfg["paths"]["model_save_path"]
TEST_PATH  = "data/processed/test_data.parquet"

print("=" * 55)
print("  Smart City Traffic — Model Evaluation")
print("=" * 55)

# ── Start Spark ───────────────────────────────────────────────
print("\n[1/4] Starting SparkSession...")
spark = SparkSession.builder \
    .appName("TrafficModelEvaluation") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# ── Load saved model ──────────────────────────────────────────
print(f"\n[2/4] Loading saved PipelineModel from: {MODEL_PATH}")
model = PipelineModel.load(MODEL_PATH)
print("      Model loaded successfully.")

# ── Load test data ────────────────────────────────────────────
print(f"\n[3/4] Loading test data from: {TEST_PATH}")
test_df = spark.read.parquet(TEST_PATH)
test_df = test_df.withColumn("label", col("congestion_label").cast(DoubleType()))
print(f"      Test rows: {test_df.count()}")

# ── Run predictions ───────────────────────────────────────────
print("\n[4/4] Running predictions and computing metrics...\n")
predictions = model.transform(test_df)

# ── Metrics ───────────────────────────────────────────────────
evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction"
)

metrics = {
    "Accuracy"          : "accuracy",
    "Weighted F1-Score" : "f1",
    "Weighted Precision": "weightedPrecision",
    "Weighted Recall"   : "weightedRecall",
}

print("─" * 45)
print("  EVALUATION METRICS")
print("─" * 45)
for name, metric in metrics.items():
    evaluator.setMetricName(metric)
    val = evaluator.evaluate(predictions)
    print(f"  {name:<22}: {val:.4f}  ({val*100:.2f}%)")
print("─" * 45)

# ── Confusion Matrix ──────────────────────────────────────────
print("\n  CONFUSION MATRIX (Actual → Predicted)")
print("  Labels: 0=Low, 1=Medium, 2=High")
print("─" * 45)

cm = predictions.groupBy("label", "prediction") \
    .count() \
    .orderBy("label", "prediction") \
    .collect()

label_map = {0.0: "Low", 1.0: "Med", 2.0: "High"}
matrix = {}
for row in cm:
    a = row["label"]
    p = row["prediction"]
    c = row["count"]
    if a not in matrix:
        matrix[a] = {}
    matrix[a][p] = c

header = f"  {'Actual':<8} | {'Pred Low':>9} {'Pred Med':>9} {'Pred High':>10}"
print(header)
print("  " + "-" * 41)
for actual in sorted(matrix.keys()):
    row_str = f"  {label_map.get(actual, '?'):<8} |"
    for pred in [0.0, 1.0, 2.0]:
        count = matrix[actual].get(pred, 0)
        row_str += f" {count:>9}"
    print(row_str)

# ── Feature Importances ───────────────────────────────────────
print("\n  FEATURE IMPORTANCES (Top 11)")
print("─" * 45)
rf_model = model.stages[-1]
feature_names = [
    "vehicle_count", "avg_speed", "hour_of_day", "day_of_week",
    "month", "is_weekend", "is_holiday", "temperature",
    "rain_mm", "snow_mm", "clouds_pct"
]
importances = rf_model.featureImportances.toArray()
fi_sorted = sorted(zip(feature_names, importances), key=lambda x: -x[1])
for feat, imp in fi_sorted:
    bar = "█" * int(imp * 50)
    print(f"  {feat:<16}: {imp:.4f}  {bar}")

print("\n✅ Evaluation complete!")
print("=" * 55)
spark.stop()
