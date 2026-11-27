#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
source "$SCRIPT_DIR/env.sh"
unset HADOOP_USER_NAME
ensure_services

echo "================================================================="
echo "Big Data Project - Stage 4(b): Apache Hive / HiveQL (Q4-Q6)"
echo "================================================================="

# Ensure HDFS warehouse directories exist cleanly for Hive 4.0.1
hdfs dfs -mkdir -p /user/hive/warehouse "$HDFS_BASE/hive_warehouse"
hdfs dfs -chmod -R 777 /user/hive "$HDFS_BASE/hive_warehouse" >/dev/null 2>&1 || true

META_DIR="${HIVE_METASTORE_DIR:-$HOME/tools/hive_metastore}"
mkdir -p "$META_DIR"
cd "$META_DIR"

if [ ! -d "metastore_db" ]; then
    echo "Initializing Apache Hive Derby Metastore..."
    schematool -dbType derby -initSchema
fi

BEELINE_BIN="${HIVE_HOME:-}/bin/beeline"
if [ ! -x "$BEELINE_BIN" ]; then
    BEELINE_BIN="$(command -v beeline)"
fi

HIVE_OUT_DIR="$PROJECT_ROOT/output/sql_results/hive"
LOCAL_HQL="$HIVE_OUT_DIR/queries_resolved.hql"
RAW_LOG="$HIVE_OUT_DIR/beeline_raw.log"
mkdir -p "$HIVE_OUT_DIR"
sed "s|REPLACE_WITH_WSL_USERNAME|$USER|g" "$SCRIPT_DIR/06_hive_queries.hql" > "$LOCAL_HQL"

export HADOOP_HEAPSIZE=2048
echo "Executing HiveQL script via Apache Hive Beeline (Embedded JDBC)..."
"$BEELINE_BIN" -u "jdbc:hive2://" --silent=true --outputformat=table -f "$LOCAL_HQL" 2>&1 | tee "$RAW_LOG"

python3 - "$RAW_LOG" "$HIVE_OUT_DIR" << 'PYEOF'
import csv, re, sys
from pathlib import Path

raw_log = Path(sys.argv[1])
out_dir = Path(sys.argv[2])
lines = raw_log.read_text(encoding="utf-8", errors="replace").splitlines()

# Parse Beeline ASCII tables (+---...---+ / | col | ... |)
tables = []
cur_rows = []
for ln in lines:
    s = ln.strip()
    if re.match(r"^\+[-+]+\+$", s):
        continue
    if s.startswith("|") and s.endswith("|"):
        cells = [c.strip() for c in s[1:-1].split("|")]
        cur_rows.append(cells)
    else:
        if len(cur_rows) >= 2:
            tables.append(cur_rows)
        cur_rows = []
if len(cur_rows) >= 2:
    tables.append(cur_rows)

clean_tables = tables
if len(clean_tables) < 3:
    raise RuntimeError(f"Expected 3 Hive Beeline result tables (Q4-Q6), found {len(clean_tables)}")

specs = [
    ("q4_market_premium.csv", "Query 4 (HiveQL Q4 -> Analytical Q1): Top 15 Punjab Mandis Ranked by Provincial Premium", clean_tables[0]),
    ("q5_seasonal_varieties.csv", "Query 5 (HiveQL Q5 -> Analytical Q2): Harvest Season Price Comparison by Variety", clean_tables[1]),
    ("q6_market_volatility.csv", "Query 6 (HiveQL Q6 -> Analytical Q3): Top 15 Volatile Mandis by Intra-Day Spread & StdDev", clean_tables[2]),
]

pretty_blocks = [
    "=================================================================",
    "Apache Hive 4.0.1 Beeline Verified Query Outputs (Q4-Q6)",
    "JDBC: jdbc:hive2:// | Table: bigdata_project_db.mango_prices_hive",
    "=================================================================",
]

for fname, title, rows in specs:
    csv_path = out_dir / fname
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(rows)
    if len(rows) < 2:
        raise RuntimeError(f"{fname} has no data rows!")
    print(f"Exported Hive CSV -> {csv_path} ({len(rows) - 1} rows)")

    # Compact aligned ASCII preview for readable terminal screenshot
    pretty_blocks.append(f"\n--- {title} ({len(rows) - 1} rows saved) ---")
    headers = rows[0]
    preview = rows[1:4]
    widths = [max(len(str(r[i])) for r in [headers] + preview) for i in range(len(headers))]
    sep = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    fmt_row = lambda r: "| " + " | ".join(str(r[i]).ljust(widths[i]) for i in range(len(headers))) + " |"
    pretty_blocks.append(sep)
    pretty_blocks.append(fmt_row(headers))
    pretty_blocks.append(sep)
    for pr in preview:
        pretty_blocks.append(fmt_row(pr))
    pretty_blocks.append(sep)

txt_path = out_dir / "hive_q4_q6_tables.txt"
txt_path.write_text("\n".join(pretty_blocks) + "\n", encoding="utf-8")
print(f"Exported Hive summary tables -> {txt_path}")
PYEOF
echo "================================================================="
