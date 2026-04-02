#!/bin/bash
echo "Stopping Spark Worker..."
/opt/spark/sbin/stop-worker.sh

echo "Stopping Spark Master..."
/opt/spark/sbin/stop-master.sh

echo "Spark cluster stopped."
