#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
source "$SCRIPT_DIR/env.sh"

HDFS_RAW_DIR="$HDFS_BASE/raw"
LOCAL_CSV="$PROJECT_ROOT/data/raw/amis_punjab_raw.csv"
RAW_HDFS_FILE="$HDFS_RAW_DIR/amis_punjab_raw.csv"
OUT_JSON="$PROJECT_ROOT/output/metrics/02_hdfs_evidence.json"
mkdir -p "$(dirname "$OUT_JSON")"

echo "================================================================="
echo "Big Data Project - Stage 2: HDFS Ingestion & Block/Replication Check"
echo "================================================================="

echo "[1/6] Verifying / Starting Hadoop HDFS daemons (jps):"
ensure_services
jps

echo ""
echo "[2/6] Creating HDFS directory structure: $HDFS_RAW_DIR"
hdfs dfs -mkdir -p "$HDFS_RAW_DIR"

echo ""
echo "[3/6] Uploading untouched raw dataset (amis_punjab_raw.csv) to HDFS:"
hdfs dfs -put -f "$LOCAL_CSV" "$RAW_HDFS_FILE"
hdfs dfs -setrep -w 1 "$RAW_HDFS_FILE"

echo ""
echo "[4/6] Listing HDFS directory contents & human-readable size:"
hdfs dfs -ls -h "$HDFS_RAW_DIR"
hdfs dfs -du -h "$HDFS_RAW_DIR"
BYTES="$(hdfs dfs -stat %b "$RAW_HDFS_FILE")"
echo "Exact Size in Bytes (hdfs dfs -stat %b): $BYTES"

echo ""
echo "[5/6] Verifying Raw Line Count directly from HDFS stream:"
LINE_COUNT="$(hdfs dfs -cat "$RAW_HDFS_FILE" | wc -l)"
DATA_ROWS=$((LINE_COUNT - 1))
echo "Total Lines (with header): $LINE_COUNT | Raw Data Records: $DATA_ROWS"

echo ""
echo "[6/6] Checking HDFS Replication Config & Block Locations (hdfs fsck):"
REP_CONF="$(hdfs getconf -confKey dfs.replication)"
echo "Configured dfs.replication = $REP_CONF (single-DataNode WSL active replication = 1)"
FSCK_OUT="$(hdfs fsck "$RAW_HDFS_FILE" -files -blocks -locations)"
echo "$FSCK_OUT"
echo ""
echo "DataNode Cluster Summary:"
hdfs dfsadmin -report | head -n 25

python3 - << PYEOF
import json, re
fsck = """$FSCK_OUT"""
blocks = re.search(r"Total blocks \(validated\):\s*(\d+)", fsck)
rep = re.search(r"Average block replication:\s*([0-9.]+)", fsck)
status = "HEALTHY" if "is HEALTHY" in fsck else "CHECK"
payload = {
    "hdfs_raw_path": "$RAW_HDFS_FILE",
    "size_bytes": int("$BYTES"),
    "size_mb": round(int("$BYTES") / (1024 * 1024), 2),
    "line_count_with_header": int("$LINE_COUNT"),
    "data_rows": int("$DATA_ROWS"),
    "configured_replication": int("$REP_CONF"),
    "actual_replication": float(rep.group(1)) if rep else 1.0,
    "total_blocks": int(blocks.group(1)) if blocks else 1,
    "fsck_status": status,
}
with open("$OUT_JSON", "w") as f:
    json.dump(payload, f, indent=2)
print("Saved HDFS metrics JSON:", payload)
PYEOF
echo "================================================================="