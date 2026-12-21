#!/usr/bin/env bash
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/env.sh"
KRAFT_CFG="$KAFKA_HOME/config/kraft/server-bigdata.properties"
KRAFT_DATA="$HOME/tools/kafka_kraft_data"
mkdir -p "$KRAFT_DATA"

cat << KEOF > "$KRAFT_CFG"
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.dirs=$KRAFT_DATA
num.partitions=3
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
KEOF

if [ ! -f "$KRAFT_DATA/meta.properties" ]; then
    CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
    "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$KRAFT_CFG"
fi

ensure_kafka
for T in amis-official-updates mango-replay-demo mandi-price-events; do
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic "$T" --partitions 3 --replication-factor 1
done
# Live broker updates are the permanent record: never let Kafka delete them (default is 7 days).
# 13_run_pipeline.sh clears MongoDB/HDFS streaming data and rebuilds it from this topic, so it must keep everything.
"$KAFKA_HOME/bin/kafka-configs.sh" --bootstrap-server 127.0.0.1:9092 --alter \
    --entity-type topics --entity-name amis-official-updates --add-config retention.ms=-1
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --describe --topic amis-official-updates
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --describe --topic mango-replay-demo