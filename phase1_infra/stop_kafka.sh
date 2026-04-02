#!/bin/bash
echo "Stopping Kafka (KRaft Mode)..."
/opt/kafka/bin/kafka-server-stop.sh
sleep 4
echo "✅ Kafka stopped."
