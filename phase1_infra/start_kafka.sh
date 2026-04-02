#!/bin/bash
echo "========================================="
echo " Starting Kafka (KRaft Mode - No Zookeeper)"
echo "========================================="

# Check if already running
if pgrep -f "kafka.Kafka" > /dev/null; then
    echo " ⚠️  Kafka is already running! Skipping."
    echo " Broker: localhost:9092"
    echo "========================================="
    exit 0
fi

# Start Kafka in daemon mode
/opt/kafka/bin/kafka-server-start.sh -daemon \
    /opt/kafka/config/server.properties

echo " Waiting for Kafka to initialize..."
sleep 6

# Health check — try to list topics
/opt/kafka/bin/kafka-topics.sh \
    --list \
    --bootstrap-server localhost:9092 > /dev/null 2>&1

if [ $? -eq 0 ]; then
    echo " ✅ Kafka is UP and healthy!"
    echo " Broker : localhost:9092"
    echo " Controller: localhost:9093"
else
    echo " ❌ Kafka failed to start. Check logs:"
    echo "    tail -50 /opt/kafka/logs/server.log"
fi
echo "========================================="
