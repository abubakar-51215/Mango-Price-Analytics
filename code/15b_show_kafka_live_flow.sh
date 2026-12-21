#!/usr/bin/env bash
# Viva Live Demonstration Inspector
# Shows the NEWEST live broker updates first: Kafka topic + offsets, latest raw Kafka messages,
# Spark consumer heartbeat, HDFS Parquet files and MongoDB (all mandis, not only Multan / Ahmadpur).
#
# Usage:
#   bash code/15b_show_kafka_live_flow.sh            # ALL live updates, newest first
#   bash code/15b_show_kafka_live_flow.sh 10         # only the latest 10
#   bash code/15b_show_kafka_live_flow.sh all entries.json   # first import entries downloaded from the Vercel page
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"
source "$SCRIPT_DIR/env.sh"

N="${1:-all}"
case "$N" in ''|*[!0-9]*) N=1000000; LABEL="ALL" ;; *) LABEL="LATEST $N" ;; esac
IMPORT_FILE="${2:-}"
TOPIC="amis-official-updates"

echo "================================================================="
echo " 0. MAKING SURE HDFS, MONGODB, KAFKA, SPARK CONSUMER AND LIVE API ARE ON"
echo "================================================================="
# Without these, new entries stay stuck and only the old ones show.
bash "$SCRIPT_DIR/15_start_live_system.sh" --services-only 2>&1 | grep -E "already running|Launched|ONLINE" || true

# Keep broker updates in Kafka forever (default was 7 days, after which Kafka deletes them).
"$KAFKA_HOME/bin/kafka-configs.sh" --bootstrap-server 127.0.0.1:9092 --alter \
    --entity-type topics --entity-name "$TOPIC" --add-config retention.ms=-1 >/dev/null 2>&1 || true

if [ -n "$IMPORT_FILE" ]; then
    echo ""
    echo "--- Importing entries made on the Vercel page: $IMPORT_FILE ---"
    python3 "$SCRIPT_DIR/11_kafka_producer.py" --mode import_json --file "$IMPORT_FILE"
    echo "Waiting 8s for the Spark consumer to write them to HDFS + MongoDB..."
    sleep 8
fi

echo ""
echo "================================================================="
echo " 1. KAFKA KRAFT BROKER & TOPIC PARTITIONS (127.0.0.1:9092)"
echo "================================================================="
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --describe --topic "$TOPIC"
echo "End offsets (partition:next offset). Total messages ever sent grows with each update:"
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server 127.0.0.1:9092 --topic "$TOPIC"

echo ""
echo "================================================================="
echo " 2. $LABEL RAW KAFKA MESSAGES IN '$TOPIC' (newest first)"
echo "================================================================="
python3 - "$N" "$TOPIC" <<'PY'
import json, sys
from kafka import KafkaConsumer, TopicPartition
n, topic = int(sys.argv[1]), sys.argv[2]
c = KafkaConsumer(bootstrap_servers="127.0.0.1:9092", enable_auto_commit=False,
                  consumer_timeout_ms=4000, value_deserializer=lambda b: b.decode("utf-8", "replace"))
parts = [TopicPartition(topic, p) for p in (c.partitions_for_topic(topic) or [])]
c.assign(parts)
c.seek_to_beginning(*parts)
msgs = []
for m in c:
    try:
        d = json.loads(m.value)
    except Exception:
        d = {}
    msgs.append((d.get("local_time_pkt") or "", m.partition, m.offset, d))
c.close()
msgs.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
print(f"Messages in topic: {len(msgs)}")
for t, p, o, d in msgs[:n]:
    print(f"  {t} | partition={p} offset={o} | {d.get('event_id','?')} | {d.get('market','?'):<14} | "
          f"{d.get('variety','?'):<12} | Rs {float(d.get('price_per_kg') or 0):.2f}/kg | {d.get('source','')}")
if not msgs:
    print("  (topic is empty)")
PY

echo ""
echo "================================================================="
echo " 3. SPARK STRUCTURED STREAMING CONSUMER & HDFS PARQUET SINK"
echo "================================================================="
if pgrep -f "11b_spark_streaming_consumer.py.*continuous" >/dev/null 2>&1; then
    echo "Continuous Spark consumer: RUNNING (PID $(pgrep -f '11b_spark_streaming_consumer.py.*continuous' | head -n1))"
else
    echo "Continuous Spark consumer: NOT RUNNING (new Kafka messages will not reach MongoDB)"
fi
if [ -f "$PROJECT_ROOT/output/streaming/consumer_heartbeat.json" ]; then
    cat "$PROJECT_ROOT/output/streaming/consumer_heartbeat.json"
fi
echo ""
echo "Newest HDFS Streaming Parquet Files (/user/$USER/bigdata_project/streaming/events):"
hdfs dfs -ls -t "/user/$USER/bigdata_project/streaming/events" 2>/dev/null | grep parquet | head -n 5 || true

echo ""
echo "================================================================="
echo " 4. MONGODB LIVE COLLECTIONS (bigdata_project) - newest first"
echo "================================================================="
mongosh --quiet bigdata_project --eval "
const N = $N;
const q = {kafka_topic: '$TOPIC'};
const total = db.live_price_events.countDocuments(q);
const last = db.live_price_events.find(q).sort({local_time_pkt:-1, stream_timestamp:-1}).limit(1).toArray()[0];
print('Total live broker updates saved in MongoDB: ' + total);
if (last) print('LATEST UPDATE: ' + last.local_time_pkt + ' | ' + last.market + ' | ' + last.variety + ' | Rs ' + last.price_per_kg + '/kg | ' + last.event_id);

print('\n--- $LABEL live updates in db.live_price_events (newest first) ---');
db.live_price_events.find(q, {_id:0, local_time_pkt:1, event_id:1, market:1, variety:1, price_per_kg:1, kafka_partition:1, kafka_offset:1, spark_batch_id:1})
  .sort({local_time_pkt:-1, stream_timestamp:-1}).limit(N).forEach(d =>
    print('  ' + d.local_time_pkt + ' | ' + d.event_id + ' | ' + String(d.market).padEnd(14) + ' | ' + String(d.variety).padEnd(12) +
          ' | Rs ' + Number(d.price_per_kg).toFixed(2) + '/kg | p=' + d.kafka_partition + ' o=' + d.kafka_offset + ' | batch ' + d.spark_batch_id));

print('\n--- Current rate per mandi/variety in db.latest_market_rates (broker updates) ---');
db.latest_market_rates.find({source_mode: {\$in: ['MANUAL_OBSERVED_AUCTION', 'AMIS_OFFICIAL_POLL']}},
  {_id:0, market:1, variety:1, price_per_kg:1, previous_price_per_kg:1, highest_price_per_kg:1, local_time_pkt:1})
  .sort({local_time_pkt:-1}).forEach(d =>
    print('  ' + d.local_time_pkt + ' | ' + String(d.market).padEnd(14) + ' | ' + String(d.variety).padEnd(12) +
          ' | now Rs ' + d.price_per_kg + ' (before ' + (d.previous_price_per_kg ?? '-') + ') | highest Rs ' + d.highest_price_per_kg));

print('\n--- Mandi summaries changed by live updates in db.market_summaries ---');
db.market_summaries.find({live_updated_at: {\$exists: true}},
  {_id:0, market:1, total_mango_obs:1, overall_avg_fqp_kg:1, live_last_rate_kg:1, live_highest_rate_kg:1, live_updated_at:1, live_events_merged:1})
  .sort({live_updated_at:-1}).forEach(d =>
    print('  ' + d.live_updated_at + ' | ' + String(d.market).padEnd(14) + ' | records ' + d.total_mango_obs + ' | avg Rs ' + d.overall_avg_fqp_kg +
          ' | last Rs ' + d.live_last_rate_kg + ' | highest Rs ' + d.live_highest_rate_kg + ' | live updates merged ' + d.live_events_merged));
"

echo ""
echo "================================================================="
echo " LIVE SCREEN ON THIS LAPTOP: http://localhost:8502"
echo " (entries made there go straight to Kafka -> Spark -> HDFS + MongoDB)"
echo "================================================================="
