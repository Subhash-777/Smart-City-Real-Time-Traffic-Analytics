# 🚦 Smart City Real-Time Traffic Analytics

A production-grade real-time data pipeline that ingests IoT sensor data,
performs ML-based congestion classification, and serves live insights
through an interactive dashboard.

## 🏗️ Architecture

```
IoT Sensors (5 zones)
      │
      ▼
┌─────────────────┐     JSON/TCP      ┌──────────────────────┐
│  Kafka Producer  │ ──────────────▶  │  Apache Kafka        │
│  (5 threads)     │                  │  topic: traffic_data │
└─────────────────┘                   │  3 partitions        │
                                      └──────────┬───────────┘
                                                 │ readStream
                                                 ▼
                                      ┌──────────────────────┐
                                      │  Spark Structured    │
                                      │  Streaming           │
                                      │  trigger: 5 seconds  │
                                      │  ┌────────────────┐  │
                                      │  │ VectorAssembler│  │
                                      │  │ StandardScaler │  │
                                      │  │ RandomForest   │  │
                                      │  └────────────────┘  │
                                      └──────────┬───────────┘
                                                 │ foreachBatch
                                                 ▼
                                      ┌──────────────────────┐
                                      │  MongoDB             │
                                      │  traffic_analytics   │
                                      │  .predictions        │
                                      └──────────┬───────────┘
                                                 │ pymongo
                                                 ▼
                                      ┌──────────────────────┐
                                      │  Streamlit Dashboard │
                                      │  localhost:8501      │
                                      │  auto-refresh: 5s    │
                                      └──────────────────────┘
```

## 📁 Project Structure

```
smart_city_traffic/
├── config/
│   └── config.yaml                  # All service configs in one place
├── data/
│   ├── raw/                         # Metro_Interstate_Traffic_Volume.csv
│   └── processed/                   # Parquet train/test splits
├── models/
│   └── rf_traffic_model/            # Saved PipelineModel (Spark ML)
├── phase1_infra/
│   └── start_kafka.sh               # Start ZooKeeper + Kafka broker
├── phase2_ml_training/
│   ├── data_prep.py                 # Feature engineering, train/test split
│   ├── train_model.py               # Random Forest training pipeline
│   └── evaluate_model.py            # Metrics: accuracy, F1, confusion matrix
├── phase3_kafka_producer/
│   └── traffic_producer.py          # 5-sensor IoT simulator with threading
├── phase4_spark_streaming/
│   ├── schema_definitions.py        # Kafka JSON schema + feature list
│   └── stream_processor.py          # Spark Structured Streaming + ML inference
├── phase5_dashboard/
│   ├── db_connector.py              # MongoDB query helpers
│   └── app.py                       # Streamlit live dashboard
├── scripts/
│   ├── start_all.sh                 # One-command full startup
│   ├── stop_all.sh                  # Graceful shutdown
│   └── status.sh                    # Health check all services
├── logs/                            # Runtime logs (auto-created)
└── requirements.txt
```

## 🚀 Quick Start (One Command)

```bash
cd ~/smart_city_traffic
bash scripts/start_all.sh
```

Then open: **http://localhost:8501**

## 🔧 Manual Start (Step by Step)

```bash
# 1. Activate virtual environment
source ~/smart_city_traffic/venv/bin/activate
cd ~/smart_city_traffic

# 2. Start MongoDB
sudo systemctl start mongod

# 3. Start Kafka
bash phase1_infra/start_kafka.sh

# 4. Terminal 1 — Kafka Producer
python phase3_kafka_producer/traffic_producer.py

# 5. Terminal 2 — Spark Streaming
python phase4_spark_streaming/stream_processor.py

# 6. Terminal 3 — Dashboard
streamlit run phase5_dashboard/app.py --theme.base dark
```

## 🧠 ML Model

| Parameter         | Value                              |
|-------------------|------------------------------------|
| Algorithm         | Random Forest Classifier           |
| Training Data     | Metro Interstate Traffic Volume    |
| Features          | 11 (volume, speed, time, weather)  |
| Classes           | Low / Medium / High congestion     |
| Accuracy          | 99.27%                             |
| Weighted F1       | 0.9927                             |
| Training Records  | ~32,400                            |
| Test Records      | 8,098                              |
| Framework         | Spark ML Pipeline                  |

## 🛠️ Tech Stack

| Layer         | Technology                  | Version |
|---------------|-----------------------------|---------|
| Message Queue | Apache Kafka                | 3.7.0   |
| Stream Engine | Spark Structured Streaming  | 3.5.1   |
| ML Framework  | Spark MLlib (Random Forest) | 3.5.1   |
| Database      | MongoDB                     | 7.x     |
| Dashboard     | Streamlit + Plotly          | 1.32+   |
| Language      | Python                      | 3.12    |
| Runtime       | Java (JDK 11/17)            | 11+     |

## 📊 Sensor Zones

| Sensor | Zone               | Base Volume | Speed Limit |
|--------|--------------------|-------------|-------------|
| A1     | City Centre        | 4,200/hr    | 50 km/h     |
| A2     | Highway I-94       | 5,500/hr    | 80 km/h     |
| A3     | Residential North  | 1,800/hr    | 40 km/h     |
| A4     | Airport Connector  | 3,200/hr    | 60 km/h     |
| A5     | Industrial South   | 2,600/hr    | 60 km/h     |

## 📜 License
MIT License — for educational and academic use.
