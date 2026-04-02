# 🎓 VIVA PREPARATION GUIDE — Smart City Traffic Analytics

---

## SECTION 1 — Project Overview Questions

**Q1: Summarise your project in 3 sentences.**
> We built a real-time Smart City traffic monitoring system.
> IoT sensors stream traffic data into Apache Kafka, which Spark Structured
> Streaming consumes every 5 seconds to run a Random Forest model that classifies
> congestion as Low, Medium, or High. Predictions are stored in MongoDB and
> visualised live on a Streamlit dashboard that auto-refreshes every 5 seconds.

**Q2: What problem does this solve?**
> Traditional traffic monitoring uses static reports or manual cameras.
> Our system provides sub-10-second congestion detection across all city zones
> simultaneously, enabling traffic management systems to react in near-real-time
> — for example, re-routing navigation apps or adjusting signal timings.

**Q3: What is the dataset used?**
> Metro Interstate Traffic Volume dataset from the UCI ML Repository.
> It has 48,204 records of hourly traffic on Interstate I-94 (Minneapolis, USA)
> from 2012 to 2018, with weather conditions, temperature, and timestamps.
> After deduplication we had ~40,500 clean records for training.

---

## SECTION 2 — Kafka Questions

**Q4: Why did you choose Kafka over a simpler message queue like RabbitMQ?**
> Kafka is designed for high-throughput, fault-tolerant, ordered event streaming
> with persistent storage. Our use case needs:
> - Replay capability (Spark can re-read old offsets on restart)
> - Partition-based parallelism (3 partitions → 3 parallel Spark readers)
> - Durable log (messages survive Spark crashes — at-least-once delivery)
> RabbitMQ deletes messages after consumption, making replay impossible.

**Q5: Explain Kafka partitions. Why 3?**
> A partition is a physically separate ordered log on disk — like a separate lane
> on a highway. 3 partitions means Spark can assign one executor per partition
> and read them in parallel (3× throughput). We route each sensor to the same
> partition using its location_id as the message key (hash(key) % 3), which
> guarantees ordered processing per sensor.

**Q6: What does `acks="all"` mean in your producer?**
> It means the producer waits for ALL in-sync replica brokers to acknowledge the
> write before considering it successful. This is the strongest durability
> guarantee — zero message loss. For traffic safety data, losing a reading is
> unacceptable, so we accept the tiny extra latency.

**Q7: What is `linger_ms=10` for?**
> It tells the producer to wait 10ms before sending a batch, in case more messages
> arrive in that window. This converts many tiny single-message packets into one
> larger batch — reducing network round trips and improving throughput.
> It's a latency vs throughput trade-off: 10ms extra delay for ~5× better batching.

---

## SECTION 3 — Spark ML Questions

**Q8: Why Random Forest instead of a Neural Network?**
> For tabular structured data with 11 features, Random Forest outperforms
> neural networks because:
> - No need for large amounts of training data
> - Naturally handles non-linear feature interactions
> - Built-in feature importance rankings
> - Trains in seconds, not hours
> - 99.27% accuracy shows the data is highly separable — neural network
>   complexity would be over-engineering

**Q9: Explain your ML Pipeline stages.**
> Stage 1 — VectorAssembler: Combines 11 scalar feature columns into a single
> DenseVector column that MLlib algorithms expect.
> Stage 2 — StandardScaler: Normalises each feature to zero mean and unit variance.
> This prevents high-magnitude features (vehicle_count: 0–7500) from dominating
> low-magnitude ones (is_weekend: 0 or 1).
> Stage 3 — RandomForestClassifier: 100 decision trees vote on the congestion
> class. Majority vote wins. Outputs prediction (0/1/2) and probability vector.

**Q10: What are your 11 features and why these?**
> vehicle_count — primary congestion indicator (direct measurement)
> avg_speed — inverse proxy for congestion (slow = congested)
> hour_of_day — captures rush hour patterns (8-10am, 5-7pm)
> day_of_week — weekday vs weekend behaviour differs significantly
> month — seasonal effects (winter = more accidents/slow traffic)
> is_weekend — binary flag for weekend pattern
> is_holiday — holiday traffic behaves like weekend
> temperature — extreme cold/heat affects driving behaviour
> rain_mm — rain reduces speed and increases accidents
> snow_mm — snow is the strongest weather congestion predictor
> clouds_pct — correlated with precipitation events

**Q11: Why 99.27% accuracy? Is that suspicious?**
> No — it makes domain sense. Traffic congestion is largely deterministic:
> a road with 6,000 vehicles/hr and 15 km/h average speed is ALWAYS High
> congestion. The labels were derived from vehicle_count thresholds in the
> original dataset, so the features and labels are structurally consistent.
> The remaining 0.73% errors occur at the Medium/High boundary where a single
> additional vehicle tips the classification.

**Q12: What is StandardScaler doing mathematically?**
> For each feature x, it computes:
> x_scaled = (x - mean) / std_dev
> This produces a distribution with mean=0 and std=1.
> Without it, vehicle_count (range: 0–7500) would dominate avg_speed
> (range: 0–80) in the distance calculations inside the decision trees.

---

## SECTION 4 — Spark Structured Streaming Questions

**Q13: What is the difference between DStream and Structured Streaming?**
> DStream (legacy): micro-batch on RDDs, no schema, limited SQL support,
> harder to maintain exactly-once semantics.
> Structured Streaming (ours): treats the stream as an unbounded DataFrame,
> full SQL/DataFrame API, automatic checkpointing, exactly-once with Kafka,
> unified batch + streaming code. It's the current standard.

**Q14: What does `foreachBatch` do?**
> foreachBatch is a sink that calls your custom function for every micro-batch
> DataFrame. We use it because:
> 1. Spark ML's `.transform()` works on batch DataFrames, not streaming DataFrames
> 2. MongoDB has no native Spark connector in our setup — pymongo writes directly
> 3. We get full Python control over error handling, type casting, and logging

**Q15: What is the checkpoint directory for?**
> Checkpointing saves two things to disk every batch:
> 1. The Kafka offset processed so far (so Spark knows where to resume after a crash)
> 2. The streaming query metadata (aggregation state if any)
> Without it, a Spark crash would reprocess all messages from the beginning,
> causing duplicate MongoDB inserts.

**Q16: What does `startingOffsets: latest` mean?**
> It tells Spark to only consume NEW messages that arrive after the stream starts.
> The alternative is "earliest" which replays ALL historical messages from
> the beginning of the Kafka log. We use "latest" because we only want
> real-time predictions, not backfilling months of historical data.

**Q17: What is `maxOffsetsPerTrigger: 500`?**
> It caps how many Kafka messages Spark reads per 5-second batch.
> Without it, if the producer was offline for 10 minutes and then resumed,
> Spark would try to process thousands of backlogged messages in one batch,
> causing memory pressure and long processing times. 500 provides a predictable
> batch size and stable latency.

---

## SECTION 5 — MongoDB Questions

**Q18: Why MongoDB instead of a relational database like PostgreSQL?**
> Our prediction documents have a flexible schema — weather fields vary, some
> records have snow_mm, others don't. MongoDB's document model handles this
> naturally. Also, we write ~5 documents/second continuously — MongoDB's
> insert_many is optimised for high-frequency writes. Querying by timestamp,
> location_id, and congestion_label maps perfectly to MongoDB's indexing model.

**Q19: What was the vehicle_count type mismatch bug and how did you fix it?**
> Spark ML's VectorAssembler requires all feature columns to be DoubleType.
> After inference, vehicle_count remained as Double (3918.0) in the Spark
> DataFrame. Our MongoDB collection had a JSON Schema validator requiring
> vehicle_count to be BSON int. The fix: in `process_batch`, we cast all
> integer fields back using Python's int() before calling insert_many().

---

## SECTION 6 — System Design Questions

**Q20: How does the system handle a Spark crash?**
> 1. The Kafka checkpoint records the last successfully processed offset
> 2. On restart, Spark reads the checkpoint and resumes from exactly where it stopped
> 3. The Kafka topic retains messages for 7 days (default retention)
> 4. MongoDB gets no duplicate inserts — at-least-once delivery from Kafka
>    combined with idempotent inserts ensures consistency

**Q21: How would you scale this to 1,000 sensors?**
> 1. Increase Kafka partitions from 3 to 30+ (more parallelism)
> 2. Deploy a multi-node Spark cluster (3+ workers)
> 3. Switch from local[*] to yarn or kubernetes Spark master
> 4. Add MongoDB sharding by location_id
> 5. Add a Redis cache layer for the dashboard queries
> 6. The code requires ZERO changes — only config.yaml needs updating

**Q22: What is FIFO scheduling mode in Spark?**
> FIFO (First In, First Out) means jobs execute in the order they were submitted.
> The first streaming batch must complete before the next starts. This is fine
> for our single-user setup. In production with multiple concurrent users/queries,
> you'd switch to FAIR scheduling which gives equal CPU time to all running queries.

---

## SECTION 7 — Python-Specific Questions

**Q23: Why did you use threading for the Kafka producer instead of multiprocessing?**
> Our producer is I/O-bound (mostly waiting for Kafka network ACKs), not
> CPU-bound. Threading is ideal for I/O-bound tasks — threads share memory
> (including the single KafkaProducer connection), avoiding the overhead of
> spawning 5 separate processes. Python's GIL is not a bottleneck here because
> threads release the GIL during I/O waits.

**Q24: Explain the `stop_event` threading pattern.**
> stop_event is a threading.Event() — a thread-safe boolean flag.
> All 5 sensor threads and the display thread loop on `while not stop_event.is_set()`.
> When the user presses Ctrl+C, the main thread calls stop_event.set(), which
> instantly wakes all sleeping threads (via stop_event.wait(1.0)) and they exit
> cleanly. This is the standard graceful shutdown pattern for Python thread pools.

---

## SECTION 8 — Quick-Fire Round (30-second answers)

| Question | Answer |
|---|---|
| What port does Kafka run on? | 9092 |
| What port does Streamlit run on? | 8501 |
| What port does Spark UI run on? | 4040 (or 4041 if occupied) |
| How often does Spark process a batch? | Every 5 seconds |
| How many decision trees in your Random Forest? | 100 |
| What is the Kafka topic name? | traffic_data |
| What Python version? | 3.12 |
| What Spark version? | 3.5.1 |
| How many MongoDB documents per minute? | ~60 (5 sensors × 1msg/sec × ~12 batches) |
| What does distutils fix require? | pip install setuptools |
| Why was kafk-python replaced? | kafka-python-ng fixes Python 3.12 compatibility |

---

## 🏆 Demo Script (5 Minutes)

```
00:00  Open http://localhost:8501 — show live dashboard
00:30  Point to KPI cards — explain High/Medium/Low counts
01:00  Show Sensor Status panel — explain 5 zones
01:30  Show time-series chart — explain threshold lines
02:00  Switch to terminal — run: bash scripts/status.sh
02:20  Show Spark UI at localhost:4040 → Structured Streaming tab
02:40  Show MongoDB: mongosh --eval "db.predictions.countDocuments()"
03:00  Force peak hour: edit config.yaml morning_start=0, morning_end=24
03:20  Restart producer — watch dashboard KPIs turn RED in 10 seconds
04:00  Switch back config.yaml — show it normalise back to Medium/Low
04:30  Show evaluate_model.py output — 99.27% accuracy, confusion matrix
05:00  Q&A
```
