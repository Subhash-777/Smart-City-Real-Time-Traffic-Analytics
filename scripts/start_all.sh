#!/bin/bash
# ============================================================
#  Smart City Traffic — ONE-COMMAND STARTUP
#  Starts: Kafka → MongoDB → Producer → Spark Stream → Dashboard
# ============================================================

set -e
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="$PROJECT_DIR/venv/bin/activate"
LOG_DIR="$PROJECT_DIR/logs"
mkdir -p "$LOG_DIR"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

info()    { echo -e "${CYAN}[INFO]${NC}  $1"; }
success() { echo -e "${GREEN}[OK]${NC}    $1"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $1"; }
error()   { echo -e "${RED}[ERROR]${NC} $1"; exit 1; }
banner()  { echo -e "\n${BOLD}${CYAN}$1${NC}\n"; }

banner "🚦 Smart City Traffic — Starting All Services"
cd "$PROJECT_DIR"

# ── Step 1: MongoDB ──────────────────────────────────────────────────────────
info "Step 1/5: Starting MongoDB..."
if sudo systemctl is-active --quiet mongod; then
    success "MongoDB already running"
else
    sudo systemctl start mongod
    sleep 2
    sudo systemctl is-active --quiet mongod && success "MongoDB started" || error "MongoDB failed to start"
fi

# ── Step 2: Kafka (ZooKeeper + Broker) ───────────────────────────────────────
info "Step 2/5: Starting Kafka..."
if pgrep -f "kafka.Kafka" > /dev/null 2>&1; then
    success "Kafka already running"
else
    bash "$PROJECT_DIR/phase1_infra/start_kafka.sh" >> "$LOG_DIR/kafka.log" 2>&1
    info "  Waiting 8s for Kafka to be ready..."
    sleep 8
    if /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092 > /dev/null 2>&1; then
        success "Kafka broker ready"
    else
        error "Kafka failed to start. Check $LOG_DIR/kafka.log"
    fi
fi

# ── Step 3: Kafka Producer ───────────────────────────────────────────────────
info "Step 3/5: Starting Kafka Producer (5 sensors)..."
if pgrep -f "traffic_producer.py" > /dev/null 2>&1; then
    success "Producer already running (PID: $(pgrep -f traffic_producer.py))"
else
    source "$VENV"
    nohup python "$PROJECT_DIR/phase3_kafka_producer/traffic_producer.py"         > "$LOG_DIR/producer.log" 2>&1 &
    PRODUCER_PID=$!
    echo "$PRODUCER_PID" > "$LOG_DIR/producer.pid"
    sleep 2
    kill -0 "$PRODUCER_PID" 2>/dev/null && success "Producer running (PID: $PRODUCER_PID)"         || error "Producer crashed. Check $LOG_DIR/producer.log"
fi

# ── Step 4: Spark Structured Streaming ───────────────────────────────────────
info "Step 4/5: Starting Spark Structured Streaming..."
if pgrep -f "stream_processor.py" > /dev/null 2>&1; then
    success "Stream processor already running (PID: $(pgrep -f stream_processor.py))"
else
    source "$VENV"
    nohup python "$PROJECT_DIR/phase4_spark_streaming/stream_processor.py"         > "$LOG_DIR/stream.log" 2>&1 &
    STREAM_PID=$!
    echo "$STREAM_PID" > "$LOG_DIR/stream.pid"
    info "  Waiting 15s for Spark to initialise..."
    sleep 15
    kill -0 "$STREAM_PID" 2>/dev/null && success "Stream processor running (PID: $STREAM_PID)"         || error "Stream processor crashed. Check $LOG_DIR/stream.log"
fi

# ── Step 5: Streamlit Dashboard ───────────────────────────────────────────────
info "Step 5/5: Starting Streamlit Dashboard..."
if pgrep -f "streamlit" > /dev/null 2>&1; then
    success "Streamlit already running"
else
    source "$VENV"
    nohup streamlit run "$PROJECT_DIR/phase5_dashboard/app.py"         --server.port 8501         --server.address localhost         --theme.base dark         > "$LOG_DIR/streamlit.log" 2>&1 &
    DASH_PID=$!
    echo "$DASH_PID" > "$LOG_DIR/streamlit.pid"
    sleep 3
    kill -0 "$DASH_PID" 2>/dev/null && success "Dashboard running (PID: $DASH_PID)"         || error "Dashboard crashed. Check $LOG_DIR/streamlit.log"
fi

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}${GREEN}╔══════════════════════════════════════════════╗${NC}"
echo -e "${BOLD}${GREEN}║   ✅  All services started successfully!     ║${NC}"
echo -e "${BOLD}${GREEN}╚══════════════════════════════════════════════╝${NC}"
echo ""
echo -e "  ${CYAN}Dashboard${NC}    →  http://localhost:8501"
echo -e "  ${CYAN}Spark UI${NC}     →  http://localhost:4040"
echo -e "  ${CYAN}Kafka${NC}        →  localhost:9092"
echo -e "  ${CYAN}MongoDB${NC}      →  localhost:27017"
echo ""
echo -e "  Logs in: ${YELLOW}$LOG_DIR/${NC}"
echo -e "  Stop with: ${YELLOW}bash scripts/stop_all.sh${NC}"
echo ""
