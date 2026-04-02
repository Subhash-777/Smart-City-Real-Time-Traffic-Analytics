#!/usr/bin/env python3
"""
Phase 4 - Schema Definitions
Defines the JSON schema for incoming Kafka messages.
Must exactly match the fields produced by traffic_producer.py.
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)

# Schema must match every field in traffic_producer.py JSON output
KAFKA_MESSAGE_SCHEMA = StructType([
    StructField("location_id",   StringType(),  True),
    StructField("zone",          StringType(),  True),
    StructField("vehicle_count", IntegerType(), True),
    StructField("avg_speed",     DoubleType(),  True),
    StructField("hour_of_day",   IntegerType(), True),
    StructField("day_of_week",   IntegerType(), True),
    StructField("month",         IntegerType(), True),
    StructField("is_weekend",    IntegerType(), True),
    StructField("is_holiday",    IntegerType(), True),
    StructField("temperature",   DoubleType(),  True),
    StructField("rain_mm",       DoubleType(),  True),
    StructField("snow_mm",       DoubleType(),  True),
    StructField("clouds_pct",    DoubleType(),  True),
    StructField("weather_main",  StringType(),  True),
    StructField("timestamp",     StringType(),  True),
])

# These must be in the SAME ORDER as in train_model.py VectorAssembler
ML_FEATURE_COLS = [
    "vehicle_count",
    "avg_speed",
    "hour_of_day",
    "day_of_week",
    "month",
    "is_weekend",
    "is_holiday",
    "temperature",
    "rain_mm",
    "snow_mm",
    "clouds_pct",
]

# Prediction integer → human-readable label
LABEL_MAP = {
    0: "Low",
    1: "Medium",
    2: "High",
}
