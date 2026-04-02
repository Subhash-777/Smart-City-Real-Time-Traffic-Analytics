#!/bin/bash
# ============================================================
#  Smart City Traffic — SERVICE STATUS CHECK
# ============================================================

GREEN='\033[0;32m'; RED='\033[0;31m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

check() {
    local name=$1; local pattern=$2
    if pgrep -f "$pattern" > /dev/null 2>&1; then
        pid=$(pgrep -f "$pattern" | head -1)
        echo -e "  ${GREEN}● RUNNING${NC}  $name  (PID: $pid)"
    else
        echo -e "  ${RED}○ STOPPED${NC}  $name"
    fi
}

echo -e "\n${BOLD}${CYAN}🚦 Smart City Traffic — Service Status${NC}\n"

check "MongoDB"                  "mongod"
check "ZooKeeper"                "zookeeper"
check "Kafka Broker"             "kafka.Kafka"
check "Kafka Producer"           "traffic_producer.py"
check "Spark Stream Processor"   "stream_processor.py"
check "Streamlit Dashboard"      "streamlit"

echo ""
echo -e "  ${CYAN}MongoDB docs:${NC}"
mongosh traffic_analytics --quiet --eval   "print('    predictions collection: ' + db.predictions.countDocuments() + ' records')"   2>/dev/null || echo "    (MongoDB not reachable)"

echo ""
echo -e "  ${CYAN}Kafka topic offsets:${NC}"
/opt/kafka/bin/kafka-consumer-groups.sh   --bootstrap-server localhost:9092   --describe --all-groups 2>/dev/null | grep traffic_data ||   echo "    (Kafka not reachable)"
echo ""
