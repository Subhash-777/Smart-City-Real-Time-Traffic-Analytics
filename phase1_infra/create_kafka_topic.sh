#!/bin/bash
echo "Creating Kafka topic: traffic_data"
/opt/kafka/bin/kafka-topics.sh \
    --create \
    --topic traffic_data \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1

echo ""
echo "Verifying topic creation..."
/opt/kafka/bin/kafka-topics.sh \
    --list \
    --bootstrap-server localhost:9092

echo ""
echo "Topic details:"
/opt/kafka/bin/kafka-topics.sh \
    --describe \
    --topic traffic_data \
    --bootstrap-server localhost:9092
