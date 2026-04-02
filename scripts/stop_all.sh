#!/bin/bash
# ============================================================
#  Smart City Traffic — GRACEFUL SHUTDOWN
# ============================================================

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="$PROJECT_DIR/logs"

GREEN='\033[0;32m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

kill_by_pid_file() {
    local name=$1; local pidfile=$2
    if [ -f "$pidfile" ]; then
        pid=$(cat "$pidfile")
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid" && echo -e "  ${GREEN}[OK]${NC} $name stopped (PID $pid)"
        fi
        rm -f "$pidfile"
    else
        pkill -f "$3" 2>/dev/null && echo -e "  ${GREEN}[OK]${NC} $name stopped" ||             echo -e "  (skipped) $name was not running"
    fi
}

echo -e "\n${BOLD}${CYAN}🛑 Stopping Smart City Traffic Services...${NC}\n"

kill_by_pid_file "Streamlit Dashboard"        "$LOG_DIR/streamlit.pid"  "streamlit"
sleep 1
kill_by_pid_file "Spark Stream Processor"     "$LOG_DIR/stream.pid"     "stream_processor.py"
sleep 2
kill_by_pid_file "Kafka Producer"             "$LOG_DIR/producer.pid"   "traffic_producer.py"
sleep 1

echo -e "  Stopping Kafka broker..."
/opt/kafka/bin/kafka-server-stop.sh  > /dev/null 2>&1 && echo -e "  ${GREEN}[OK]${NC} Kafka broker stopped"
sleep 2
/opt/kafka/bin/zookeeper-server-stop.sh > /dev/null 2>&1 && echo -e "  ${GREEN}[OK]${NC} ZooKeeper stopped"

echo -e "\n${GREEN}✅ All services stopped.${NC}\n"
