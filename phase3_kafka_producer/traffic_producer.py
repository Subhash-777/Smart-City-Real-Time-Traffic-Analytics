#!/usr/bin/env python3
"""
Phase 3 - Kafka Traffic Producer
Simulates 5 smart city sensor nodes (A1-A5).
Each sensor streams real-time traffic JSON to the 'traffic_data' Kafka topic.
Features peak-hour logic, weather variation, and dataset-driven realism.
"""

import os, sys, pyspark
os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)

import json
import time
import random
import threading
import yaml
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ── Load config ───────────────────────────────────────────────────────────────
with open("config/config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

BOOTSTRAP_SERVERS = cfg["kafka"]["bootstrap_servers"]
TOPIC             = cfg["kafka"]["topic"]
LOCATIONS         = cfg["locations"]                  # ["A1","A2","A3","A4","A5"]
PEAK_HOURS        = cfg["peak_hours"]

# ── Sensor location metadata (for viva: different zones of the smart city) ───
LOCATION_META = {
    "A1": {"zone": "City Centre",      "base_volume": 4200, "speed_limit": 50},
    "A2": {"zone": "Highway I-94",     "base_volume": 5500, "speed_limit": 80},
    "A3": {"zone": "Residential North","base_volume": 1800, "speed_limit": 40},
    "A4": {"zone": "Airport Connector","base_volume": 3200, "speed_limit": 60},
    "A5": {"zone": "Industrial South", "base_volume": 2600, "speed_limit": 60},
}

# ── Weather pool (mirrors UCI dataset weather conditions) ─────────────────────
WEATHER_CONDITIONS = [
    {"weather_main": "Clear",   "temp_k": 295.0, "rain_mm": 0.0,  "snow_mm": 0.0, "clouds_pct": 1},
    {"weather_main": "Clouds",  "temp_k": 288.0, "rain_mm": 0.0,  "snow_mm": 0.0, "clouds_pct": 75},
    {"weather_main": "Rain",    "temp_k": 283.0, "rain_mm": 2.5,  "snow_mm": 0.0, "clouds_pct": 90},
    {"weather_main": "Snow",    "temp_k": 270.0, "rain_mm": 0.0,  "snow_mm": 1.2, "clouds_pct": 90},
    {"weather_main": "Fog",     "temp_k": 278.0, "rain_mm": 0.0,  "snow_mm": 0.0, "clouds_pct": 90},
    {"weather_main": "Drizzle", "temp_k": 281.0, "rain_mm": 0.5,  "snow_mm": 0.0, "clouds_pct": 75},
    {"weather_main": "Clear",   "temp_k": 305.0, "rain_mm": 0.0,  "snow_mm": 0.0, "clouds_pct": 1},
    {"weather_main": "Clouds",  "temp_k": 279.0, "rain_mm": 0.0,  "snow_mm": 0.0, "clouds_pct": 40},
]

# ── Shared state ──────────────────────────────────────────────────────────────
stats_lock   = threading.Lock()
global_stats = {loc: {"sent": 0, "errors": 0, "last_label": "—"} for loc in LOCATIONS}
stop_event   = threading.Event()

# ─────────────────────────────────────────────────────────────────────────────
#  CORE LOGIC: Generate one realistic traffic reading for a location
# ─────────────────────────────────────────────────────────────────────────────
def generate_traffic_record(location_id: str) -> dict:
    now       = datetime.now()
    hour      = now.hour
    dow       = now.weekday()         # 0=Mon ... 6=Sun
    month     = now.month
    is_weekend = 1 if dow >= 5 else 0

    meta       = LOCATION_META[location_id]
    base_vol   = meta["base_volume"]
    speed_lim  = meta["speed_limit"]

    # ── Peak-hour logic ───────────────────────────────────────────────────────
    # Morning peak: 08:00–10:00  |  Evening peak: 17:00–19:00
    morning_peak = PEAK_HOURS["morning_start"] <= hour < PEAK_HOURS["morning_end"]
    evening_peak = PEAK_HOURS["evening_start"] <= hour < PEAK_HOURS["evening_end"]
    night_hours  = hour < 5 or hour >= 23

    if morning_peak or evening_peak:
        # Rush hour: high volume, slow speed
        volume_multiplier = random.uniform(1.3, 1.6)
        speed_factor      = random.uniform(0.25, 0.45)   # 25-45% of speed limit
        label_hint        = "High"
    elif night_hours:
        # Night: very low volume, fast
        volume_multiplier = random.uniform(0.10, 0.25)
        speed_factor      = random.uniform(0.85, 1.0)    # near speed limit
        label_hint        = "Low"
    elif is_weekend:
        # Weekend daytime: moderate, slightly less
        volume_multiplier = random.uniform(0.55, 0.85)
        speed_factor      = random.uniform(0.60, 0.80)
        label_hint        = "Medium"
    else:
        # Normal weekday off-peak
        volume_multiplier = random.uniform(0.65, 1.0)
        speed_factor      = random.uniform(0.50, 0.75)
        label_hint        = "Medium"

    # Compute vehicle_count and avg_speed
    vehicle_count = int(base_vol * volume_multiplier + random.gauss(0, 80))
    vehicle_count = max(0, min(vehicle_count, 7500))

    avg_speed = round(speed_lim * speed_factor + random.gauss(0, 2.0), 1)
    avg_speed = max(5.0, min(avg_speed, float(speed_lim)))

    # ── Weather (rotates every ~10 messages for realism) ─────────────────────
    weather_idx = (int(time.time()) // 300) % len(WEATHER_CONDITIONS)
    weather     = WEATHER_CONDITIONS[weather_idx].copy()
    # Add small noise to temperature
    weather["temp_k"] = round(weather["temp_k"] + random.uniform(-2.0, 2.0), 2)

    return {
        "location_id"  : location_id,
        "zone"         : meta["zone"],
        "vehicle_count": vehicle_count,
        "avg_speed"    : avg_speed,
        "hour_of_day"  : hour,
        "day_of_week"  : dow,
        "month"        : month,
        "is_weekend"   : is_weekend,
        "is_holiday"   : 0,
        "temperature"  : weather["temp_k"],
        "rain_mm"      : weather["rain_mm"],
        "snow_mm"      : weather["snow_mm"],
        "clouds_pct"   : weather["clouds_pct"],
        "weather_main" : weather["weather_main"],
        "timestamp"    : now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "_hint_label"  : label_hint    # for display only, not used by ML
    }


# ─────────────────────────────────────────────────────────────────────────────
#  PRODUCER THREAD: one thread per sensor location
# ─────────────────────────────────────────────────────────────────────────────
def sensor_thread(location_id: str, producer: KafkaProducer, interval: float):
    """Continuously sends traffic records for one sensor location."""
    while not stop_event.is_set():
        try:
            record = generate_traffic_record(location_id)
            label_hint = record.pop("_hint_label")  # remove from payload
            payload = json.dumps(record).encode("utf-8")

            producer.send(
                TOPIC,
                key=location_id.encode("utf-8"),
                value=payload
            )

            with stats_lock:
                global_stats[location_id]["sent"]       += 1
                global_stats[location_id]["last_label"]  = label_hint

        except KafkaError as e:
            with stats_lock:
                global_stats[location_id]["errors"] += 1
            print(f"  ❌ [{location_id}] Kafka error: {e}")

        stop_event.wait(interval + random.uniform(-0.2, 0.5))  # slight jitter


# ─────────────────────────────────────────────────────────────────────────────
#  STATS DISPLAY: refreshes in terminal every 2 seconds
# ─────────────────────────────────────────────────────────────────────────────
def stats_display():
    """Prints a live stats table in the terminal."""
    LABEL_COLOR = {"High": "\033[91m", "Medium": "\033[93m", "Low": "\033[92m", "—": "\033[0m"}
    RESET = "\033[0m"
    CLEAR = "\033[2J\033[H"

    start_time = time.time()
    while not stop_event.is_set():
        uptime = int(time.time() - start_time)
        now    = datetime.now()
        hour   = now.hour

        # Detect peak hour
        morning = PEAK_HOURS["morning_start"] <= hour < PEAK_HOURS["morning_end"]
        evening = PEAK_HOURS["evening_start"] <= hour < PEAK_HOURS["evening_end"]
        period  = "🔴 MORNING PEAK" if morning else ("🔴 EVENING PEAK" if evening else "🟢 Normal Traffic")

        print(CLEAR, end="")
        print("=" * 62)
        print("  🚦 Smart City Traffic Producer — LIVE")
        print(f"  Topic   : {TOPIC}  |  Broker: {BOOTSTRAP_SERVERS}")
        print(f"  Time    : {now.strftime('%Y-%m-%d %H:%M:%S')}  |  Uptime: {uptime}s")
        print(f"  Period  : {period}")
        print("=" * 62)
        print(f"  {'Sensor':<8} {'Zone':<22} {'Sent':>6} {'Errors':>7} {'Last Congestion':>16}")
        print("  " + "-" * 60)

        with stats_lock:
            total_sent = 0
            for loc in LOCATIONS:
                s    = global_stats[loc]
                zone = LOCATION_META[loc]["zone"]
                lbl  = s["last_label"]
                col  = LABEL_COLOR.get(lbl, "")
                total_sent += s["sent"]
                print(f"  {loc:<8} {zone:<22} {s['sent']:>6} {s['errors']:>7}   {col}{lbl:<14}{RESET}")

        print("  " + "-" * 60)
        print(f"  Total messages sent: {total_sent}")
        print("  Press Ctrl+C to stop.")
        print("=" * 62)
        time.sleep(2)


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────────────────────────────────────
def main():
    print("=" * 62)
    print("  🚦 Smart City Traffic Kafka Producer")
    print(f"  Connecting to Kafka at {BOOTSTRAP_SERVERS}...")
    print("=" * 62)

    # ── Connect to Kafka ──────────────────────────────────────────────────────
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            acks="all",              # wait for leader + all ISR replicas to ack
            retries=3,
            linger_ms=10,            # batch small messages for efficiency
            batch_size=16384,        # 16KB batch
            compression_type="gzip", # compress JSON payloads
            value_serializer=lambda v: v,
            key_serializer=lambda k: k,
        )
        print("  ✅ Connected to Kafka broker!")
    except NoBrokersAvailable:
        print("  ❌ ERROR: Kafka broker not reachable at", BOOTSTRAP_SERVERS)
        print("     Run: ~/smart_city_traffic/phase1_infra/start_kafka.sh")
        sys.exit(1)

    # ── Print one sample message ──────────────────────────────────────────────
    sample = generate_traffic_record("A1")
    sample.pop("_hint_label", None)
    print("\n  Sample message structure:")
    print("  " + json.dumps(sample, indent=2).replace("\n", "\n  "))

    print(f"\n  Starting {len(LOCATIONS)} sensor threads...")
    print("  Interval: ~1 message/sensor/second (with jitter)")
    time.sleep(2)

    # ── Launch one thread per sensor ──────────────────────────────────────────
    threads = []
    for loc in LOCATIONS:
        t = threading.Thread(
            target=sensor_thread,
            args=(loc, producer, 1.0),  # 1 second interval per sensor
            daemon=True,
            name=f"Sensor-{loc}"
        )
        t.start()
        threads.append(t)
        time.sleep(0.2)  # stagger start by 200ms to avoid burst

    # ── Launch stats display thread ───────────────────────────────────────────
    display_thread = threading.Thread(target=stats_display, daemon=True, name="StatsDisplay")
    display_thread.start()

    # ── Run until Ctrl+C ──────────────────────────────────────────────────────
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n\n  🛑 Stopping producer...")
        stop_event.set()
        time.sleep(2)

        producer.flush()
        producer.close()

        total = sum(global_stats[l]["sent"] for l in LOCATIONS)
        print(f"  ✅ Producer stopped. Total messages sent: {total}")
        print("=" * 62)


if __name__ == "__main__":
    main()
