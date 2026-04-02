#!/usr/bin/env python3
"""
Phase 2 - Step 1: Data Preparation
Loads the UCI Metro Interstate Traffic Volume CSV,
cleans it, engineers features, labels congestion,
and saves a processed CSV for Spark ML training.
import os, pyspark
# Always use PySpark's own bundled JARs — avoids SPARK_HOME conflicts
os.environ['SPARK_HOME'] = os.path.dirname(pyspark.__file__)
os.environ['PYSPARK_PYTHON'] = os.sys.executable
"""

import pandas as pd
import numpy as np
import os
import yaml

# ── Load config ───────────────────────────────────────────────
with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

RAW_PATH  = cfg["paths"]["raw_data"]
PROC_PATH = cfg["paths"]["processed_data"]

print("=" * 55)
print("  Smart City Traffic — Data Preparation")
print("=" * 55)

# ── 1. Load raw CSV ───────────────────────────────────────────
print(f"\n[1/6] Loading dataset from: {RAW_PATH}")
df = pd.read_csv(RAW_PATH)
print(f"      Raw shape: {df.shape}")

# ── 2. Deduplicate ────────────────────────────────────────────
print("\n[2/6] Removing duplicates...")
df = df.drop_duplicates(subset=["date_time", "traffic_volume"])
print(f"      After dedup: {df.shape}")

# ── 3. Parse datetime ─────────────────────────────────────────
print("\n[3/6] Parsing datetime features...")
df["date_time"] = pd.to_datetime(df["date_time"], format="%Y-%m-%d %H:%M:%S", errors="coerce")
df = df.dropna(subset=["date_time"])

df["hour_of_day"]  = df["date_time"].dt.hour.astype(int)
df["day_of_week"]  = df["date_time"].dt.dayofweek.astype(int)   # 0=Mon ... 6=Sun
df["month"]        = df["date_time"].dt.month.astype(int)
df["is_weekend"]   = (df["day_of_week"] >= 5).astype(int)

# ── 4. Feature engineering ────────────────────────────────────
print("\n[4/6] Engineering features...")

# Holiday flag: NaN = no holiday
df["is_holiday"] = (~df["holiday"].isna()).astype(int)

# Rename / clean numeric cols
df["temperature"] = df["temp"].astype(float)          # Kelvin
df["rain_mm"]     = df["rain_1h"].astype(float)
df["snow_mm"]     = df["snow_1h"].astype(float)
df["clouds_pct"]  = df["clouds_all"].astype(float)

# vehicle_count = traffic_volume directly (sensor reading)
df["vehicle_count"] = df["traffic_volume"].astype(int)

# avg_speed — synthetic inverse: high volume → low speed
# Formula: max(5.0, 80.0 - volume/100)
# volume=0   → 80 km/h  (free flow)
# volume=2000 → 60 km/h  (medium)
# volume=4000 → 40 km/h  (congested)
# volume=6000 → 20 km/h  (heavy)
# volume=7280 → 7.2 km/h (gridlock)
df["avg_speed"] = (80.0 - df["vehicle_count"] / 100.0).clip(lower=5.0)

# Add slight random noise to avg_speed for realism
np.random.seed(42)
noise = np.random.normal(0, 2.0, len(df))
df["avg_speed"] = (df["avg_speed"] + noise).clip(lower=5.0).round(2)

# ── 5. Label congestion ───────────────────────────────────────
print("\n[5/6] Labeling congestion levels...")
# 0 = Low     (traffic_volume < 2000)
# 1 = Medium  (2000 <= traffic_volume < 4000)
# 2 = High    (traffic_volume >= 4000)
def label_congestion(vol):
    if vol < 2000:
        return 0
    elif vol < 4000:
        return 1
    else:
        return 2

df["congestion_label"] = df["vehicle_count"].apply(label_congestion)

# Label distribution
dist = df["congestion_label"].value_counts().sort_index()
label_map = {0: "Low", 1: "Medium", 2: "High"}
for k, v in dist.items():
    pct = v / len(df) * 100
    print(f"      {label_map[k]:8s} (label={k}): {v:6d} rows  ({pct:.1f}%)")

# ── 6. Select final feature columns ──────────────────────────
print("\n[6/6] Saving processed dataset...")

FEATURE_COLS = [
    "vehicle_count", "avg_speed", "hour_of_day", "day_of_week",
    "month", "is_weekend", "is_holiday", "temperature",
    "rain_mm", "snow_mm", "clouds_pct", "congestion_label"
]

df_final = df[FEATURE_COLS].copy()
df_final = df_final.dropna()

os.makedirs(os.path.dirname(PROC_PATH), exist_ok=True)
df_final.to_csv(PROC_PATH, index=False)

print(f"      Saved {len(df_final)} rows → {PROC_PATH}")
print(f"      Feature columns: {FEATURE_COLS[:-1]}")
print(f"      Target column  : congestion_label")
print("\n✅ Data preparation complete!")
print("=" * 55)
