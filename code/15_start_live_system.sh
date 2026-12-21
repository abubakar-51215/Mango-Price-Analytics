#!/usr/bin/env bash
# 1-Command Live System Launcher for Viva & Year-Round Broker Streaming
# Starts: HDFS + MongoDB + Kafka 3.9 KRaft + Continuous Spark Structured Streaming Consumer + Streamlit
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"
source "$SCRIPT_DIR/env.sh"

SERVICES_ONLY=0
if [ "${1:-}" = "--services-only" ]; then
    SERVICES_ONLY=1
fi

mkdir -p "$PROJECT_ROOT/logs" "$PROJECT_ROOT/output/streaming"

echo "================================================================="
echo " [1/4] Starting HDFS (NameNode/DataNode) & MongoDB 8.0 (27017)..."
echo "================================================================="
ensure_services

echo "================================================================="
echo " [2/4] Starting Apache Kafka 3.9.0 KRaft & Verifying Dual Topics..."
echo "================================================================="
bash "$SCRIPT_DIR/11_kafka_setup.sh" >/dev/null 2>&1 || ensure_kafka
# Keep live broker updates in Kafka forever (Kafka default deletes them after 7 days).
"$KAFKA_HOME/bin/kafka-configs.sh" --bootstrap-server 127.0.0.1:9092 --alter \
    --entity-type topics --entity-name amis-official-updates --add-config retention.ms=-1 >/dev/null 2>&1 || true

echo "================================================================="
echo " [3/4] Starting Continuous Spark Structured Streaming Consumer..."
echo "================================================================="
if pgrep -f "11b_spark_streaming_consumer.py.*continuous" >/dev/null 2>&1; then
    echo " -> Continuous Spark Consumer is already running (PID: $(pgrep -f '11b_spark_streaming_consumer.py.*continuous' | tr '\n' ' '))"
else
    rm -f "$PROJECT_ROOT/output/streaming/consumer_heartbeat.json"
    nohup spark-submit \
        --driver-memory 2g \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
        "$SCRIPT_DIR/11b_spark_streaming_consumer.py" --mode continuous \
        >> "$PROJECT_ROOT/logs/11b_continuous_consumer.log" 2>&1 &
    CONSUMER_PID=$!
    echo " -> Launched Spark Continuous Consumer (PID: $CONSUMER_PID). Waiting for stream initialization..."
    for _ in $(seq 1 35); do
        if [ -f "$PROJECT_ROOT/output/streaming/consumer_heartbeat.json" ]; then
            break
        fi
        sleep 1
    done
fi

cp "$SCRIPT_DIR/12_streamlit_dashboard.py" "$PROJECT_ROOT/dashboard/app.py"

# Live Broker API: lets the Vercel page (opened on this laptop) send entries straight to Kafka.
if pgrep -f "16_live_api.py" >/dev/null 2>&1; then
    echo " -> Live Broker API (Vercel page -> Kafka) is already running on http://localhost:8502"
else
    nohup python3 "$SCRIPT_DIR/16_live_api.py" >> "$PROJECT_ROOT/logs/16_live_api.log" 2>&1 &
    echo " -> Launched Live Broker API (Vercel page -> Kafka) on http://localhost:8502 (PID: $!)"
fi

if [ "$SERVICES_ONLY" -eq 1 ]; then
    echo "All background streaming services (HDFS, MongoDB, Kafka, Spark Consumer, Live API) are ONLINE!"
    exit 0
fi

echo "================================================================="
echo " [4/4] Launching Live Streamlit Dashboard on http://localhost:8501"
echo "================================================================="
exec streamlit run "$SCRIPT_DIR/12_streamlit_dashboard.py" --server.port 8501
