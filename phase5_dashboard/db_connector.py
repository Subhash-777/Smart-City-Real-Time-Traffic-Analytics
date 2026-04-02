#!/usr/bin/env python3
"""Phase 5 - MongoDB Query Helpers for Streamlit Dashboard"""

from pymongo import MongoClient
from datetime import datetime, timezone, timedelta
import pandas as pd
import yaml

with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

MONGO_URI = cfg["mongodb"]["uri"]
MONGO_DB  = cfg["mongodb"]["database"]
MONGO_COL = cfg["mongodb"]["collection"]

_client = None

def _get_col():
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
    return _client[MONGO_DB][MONGO_COL]


def get_latest_records(n=10):
    col = _get_col()
    cursor = col.find(
        {},
        {"_id": 0, "location_id": 1, "zone": 1, "vehicle_count": 1,
         "avg_speed": 1, "congestion_label": 1, "timestamp": 1,
         "weather_main": 1, "temperature": 1}
    ).sort("processed_at", -1).limit(n)
    records = list(cursor)
    if not records:
        return pd.DataFrame()
    df = pd.DataFrame(records)
    df["temperature_c"] = (df["temperature"] - 273.15).round(1)
    return df[["location_id", "zone", "vehicle_count", "avg_speed",
               "congestion_label", "weather_main", "temperature_c", "timestamp"]]


def get_congestion_counts():
    col = _get_col()
    pipeline = [
        {"$sort": {"processed_at": -1}},
        {"$limit": 100},
        {"$group": {"_id": "$congestion_label", "count": {"$sum": 1}}}
    ]
    result = {doc["_id"]: doc["count"] for doc in col.aggregate(pipeline)}
    total = sum(result.values())
    return {
        "High":   result.get("High",   0),
        "Medium": result.get("Medium", 0),
        "Low":    result.get("Low",    0),
        "Total":  total
    }


def get_timeseries(minutes=15):
    col = _get_col()
    since = (
        datetime.now(timezone.utc) - timedelta(minutes=minutes)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    cursor = col.find(
        {"timestamp": {"$gte": since}},
        {"_id": 0, "location_id": 1, "vehicle_count": 1,
         "timestamp": 1, "congestion_label": 1}
    ).sort("timestamp", 1)
    docs = list(cursor)
    if not docs:
        return pd.DataFrame()
    df = pd.DataFrame(docs)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    return df


def get_location_stats():
    col = _get_col()
    pipeline = [
        {"$sort": {"processed_at": -1}},
        {"$group": {
            "_id":           "$location_id",
            "zone":          {"$first": "$zone"},
            "latest_label":  {"$first": "$congestion_label"},
            "latest_volume": {"$first": "$vehicle_count"},
            "latest_speed":  {"$first": "$avg_speed"},
            "latest_ts":     {"$first": "$timestamp"},
            "all_labels":    {"$push": "$congestion_label"}
        }},
        {"$sort": {"_id": 1}}
    ]
    docs = list(col.aggregate(pipeline))
    if not docs:
        return pd.DataFrame()
    rows = []
    for d in docs:
        labels = d.get("all_labels", [])
        rows.append({
            "location_id":   d["_id"],
            "zone":          d.get("zone", ""),
            "latest_label":  d.get("latest_label", ""),
            "latest_volume": d.get("latest_volume", 0),
            "latest_speed":  round(d.get("latest_speed", 0), 1),
            "latest_ts":     d.get("latest_ts", ""),
            "high_count":    labels.count("High"),
            "med_count":     labels.count("Medium"),
            "low_count":     labels.count("Low"),
        })
    return pd.DataFrame(rows)


def get_total_processed():
    return _get_col().count_documents({})
