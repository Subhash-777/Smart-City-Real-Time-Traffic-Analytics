#!/bin/bash
echo "========================================="
echo " Starting Spark Master Node..."
echo "========================================="
/opt/spark/sbin/start-master.sh
sleep 3

echo "========================================="
echo " Starting Spark Worker Node..."
echo "========================================="
/opt/spark/sbin/start-worker.sh spark://localhost:7077
sleep 3

echo "========================================="
echo " Spark Cluster is UP!"
echo " Master UI: http://localhost:8080"
echo "========================================="
