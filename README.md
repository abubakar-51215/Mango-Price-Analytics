# 🥭 Mango Price Analytics — Pakistan Mango Mandi Analytics & Live Monitor

**CS-323 / CS323L Big Data Analytics — End-to-End Semester Project**
**Track:** Custom Approved Track — Agricultural Wholesale Market Analytics (AMIS Punjab)
**Topic:** Pakistan Official Wholesale Agricultural Market Analytics & Live Price Streaming (AMIS Punjab — Primary Focus: Mango Varieties)

[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)](https://www.python.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.67.0-red?logo=streamlit)](https://streamlit.io/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0.1-orange?logo=apachespark)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9-black?logo=apachekafka)](https://kafka.apache.org/)
[![MongoDB](https://img.shields.io/badge/MongoDB-8.0.4-green?logo=mongodb)](https://www.mongodb.com/)
[![Hive](https://img.shields.io/badge/Apache%20Hive-4.0.1-yellow)](https://hive.apache.org/)
[![Hadoop](https://img.shields.io/badge/Hadoop%20HDFS-3.4.2-yellow?logo=apachehadoop)](https://hadoop.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> **Live dashboard:** 🚀 [https://mango-price-analytics.vercel.app](https://mango-price-analytics.vercel.app) — the Pro dashboard (`dashboard/Mango_Mandi_Dashboard-Pro.html`, also served as `index.html`): Day/Night theme, English/Urdu, fully offline, hand-drawn SVG charts, no external requests.

![Dashboard preview](screenshots/14_dashboard_preview.png)

**University:** Air University Multan Campus — Department of Computer Science
**Course:** CS-323 / CS323L Big Data Analytics (BSCS-B)
**Instructor:** Mr. Abdul Ghani (written approval granted for the non-list AMIS Punjab dataset)

---

## About

Agricultural wholesalers, orchard growers, and mandi traders across Punjab rely on fragmented daily wholesale bulletins from the Punjab Agriculture Marketing Information Service (**AMIS**, <http://www.amis.pk>), making cross-market comparison, seasonal planning, and volatility analysis difficult without a unified distributed analytics pipeline.

This project builds that pipeline end to end: **577,909 genuine AMIS records** (72.61 MB) across **124 Punjab mandis** — **126,543 clean Mango rows** across **7 official varieties** and **122 mandis** (2020–2026) — ingested into HDFS, cleaned with PySpark, analysed with Spark SQL + HiveQL, modelled with Spark MLlib, stored in MongoDB, streamed through dual-topic Kafka, and presented in an interactive Streamlit + standalone HTML dashboard.

**Big Data 5Vs:**

- **Volume:** `577,909` genuine official AMIS Punjab rows (`72.61 MB` CSV) stored in HDFS (`126,580` Mango + `6` year-round crops to surpass `500,000` real rows without synthetic duplication).
- **Velocity:** Daily/weekly AMIS bulletins combined with real-time Apache Kafka KRaft dual-topic streaming (`amis-official-updates` + `mango-replay-demo`) and Spark Structured Streaming.
- **Variety:** Multi-crop records (`13` commodities, `7` Mango varieties), nested JSON/MongoDB documents, Parquet columnar tables, and `MIN_QUOTE`/`FQP_MODAL`/`MAX_QUOTE` quote states.
- **Veracity:** Automated 6-check audit and PySpark cleaning: `187` clerical price typos removed (`184` generic + `3` Mango-only), `PKR/100kg` normalized to `PKR/kg`, and `513,389` missing arrival quantities strictly preserved as SQL `NULL`.
- **Value:** Actionable decision intelligence for growers and mandi traders: cross-mandi price premiums, seasonal dips/peaks, volatility risk, and 2026 price forecasting.

**Three core analytical questions:**

1. **Q1 — Market & variety extremes:** Which Punjab wholesale markets report the highest and lowest average prices across official Mango varieties?
2. **Q2 — Seasonal & multi-year evolution:** How do Mango wholesale rates change across harvest months, seasons, and multi-year horizons?
3. **Q3 — Volatility & spread:** Which Punjab markets and Mango varieties experience the sharpest price fluctuations and intra-day spreads?

**Key numbers**

| | |
|---|---|
| Raw AMIS records | **577,909** (72.61 MB, 124 mandis, 13 commodities) |
| Clean rows after audit | **577,722** (187 clerical typos rejected) |
| Mango rows (clean) | **126,543** · 7 varieties · 122 mandis · 2020–2026 |
| Mango season | May–October (off-season: last official report **2026-10-20**, Hazro Chaunsa Rs 330/kg) |
| ML — LinearRegression | **R² = 0.9054**, MAE Rs 10.81/kg |
| ML — RandomForest | R² = 0.6973, MAE Rs 24.13/kg |
| K-Means | k = 2 (train silhouette 0.4576, held-out test 0.3486) |
| Kafka streaming | 160 observations × 3 quote states = **480 persisted events** |

---

## Group Members & Stage Ownership

| Role | Name | Registration No. | Primary Stage & Viva Ownership |
| :--- | :--- | :--- | :--- |
| **Group Leader** | **Abubakar** | `233534` | **Stages 1–3:** AMIS data acquisition, 6-check audit, HDFS ingestion, PySpark RDD + DataFrame cleaning |
| **Member 2** | **Ahmad Alam** | `233566` | **Stages 4–6a:** Spark SQL (Q1–Q3), HiveQL Beeline (Q4–Q6), MongoDB modelling & aggregations, time-split MLlib regression |
| **Member 3** | **M Umer** | `233538` | **Stages 6b–9:** K-Means, dual-topic Kafka KRaft + Spark Streaming, interactive dashboards, 2-page PDF & integration |

---

## Technology Stack (Native WSL Ubuntu — Zero Docker)

- **Hadoop / HDFS:** `3.4.2` (single-DataNode WSL cluster, replication factor `1`)
- **Apache Spark & Spark MLlib:** `4.0.1` (Scala 2.13.16, Java 17, Python deps in [`requirements.txt`](requirements.txt))
- **Apache Hive:** `4.0.1` (embedded Derby metastore + Beeline JDBC)
- **MongoDB & Mongosh:** `8.0.4` / `2.3.8` (collections: `mango_prices`, `market_summaries`, `commodity_overview`, `live_price_events`, `latest_market_rates`)
- **Apache Kafka:** `3.9.0` (KRaft single-broker, dual topics, zero ZooKeeper)
- **Visualisation:** Streamlit `1.67.0` + Plotly `7.1.0` + standalone Pro HTML dashboard (Day/Night theme, English/Urdu, fully offline, hand-drawn SVG charts, 1-line insight caption under every chart)

---

## Project Structure

```text
Mango-Price-Analytics/
├── README.md
├── LICENSE                          # MIT
├── SECURITY.md
├── .gitignore
├── requirements.txt                 # Python package dependencies
├── problem_notes.md                 # Source audit & data-quality decisions
├── VIDEO_AND_VIVA_GUIDE.md          # 5-minute video & live viva guide
├── CS323L_Project_Group_233534.pdf  # Strict 2-page A4 report (also in report/)
├── code/                            # Runnable pipeline scripts (00..17 + env.sh)
├── scripts/                         # Synchronized script mirror (same as code/)
├── dashboard/
│   ├── app.py                       # Streamlit dashboard (Midnight-Violet / Pearl-Light)
│   ├── Mango_Mandi_Dashboard-Pro.html  # Final standalone interactive HTML dashboard (Day/Night + EN/UR)
│   ├── index.html                   # Same as Pro dashboard — served at / on Vercel
│   ├── 13_dashboard.png             # 6-panel executive showcase
│   ├── report_chart1_trends_markets.png
│   ├── report_chart2_volatility_ml.png
│   └── vercel.json                  # Serves index.html at /
├── data_sample/
│   └── amis_punjab_sample.csv       # Genuine stratified AMIS sample (2.95 MB)
├── output/
│   ├── dashboard/dashboard_data.json
│   ├── metrics/                     # Stage 1..7 verified JSON evidence
│   ├── sql_results/hive/            # q4_market_premium, q5_seasonal_varieties, q6_market_volatility
│   ├── sql_results/spark_sql/       # q1..q3 CSV outputs
│   └── streaming/                   # AMIS poller status & persisted replay events (JSONL)
├── queries/
│   ├── spark_sql/                   # q1..q3 .sql files
│   ├── hive/                        # 06_hive_queries.hql
│   └── mongodb/                     # 08_mongodb_queries.js
├── report/
│   ├── CS323L_Project_Group_233534.pdf   # Strict 2-page A4 academic report
│   ├── CS323L_Project_Group_233534.docx  # Same report as Word
│   ├── fig1_pipeline.png
│   ├── fig2_variety_trends.png
│   └── fig3_ml_holdout.png
└── screenshots/                     # 15 terminal + pipeline screenshots (01..15)
```

> Full raw datasets (`data/raw/`) and Spark model directories (`models/`) are stored locally / in HDFS and excluded from this repository per guideline.

---

## Pipeline — Stages 0–9

| Stage | What happens | Entry point |
|---|---|---|
| 0 | Environment & version check | `code/00_environment_check.sh` |
| 1 | Fetch genuine AMIS Punjab records + 6-check audit (≥500k rows) | `code/01_fetch_amis_data.py`, `code/01b_audit_raw_data.py` |
| 2 | Ingest untouched raw CSV into HDFS, verify blocks/replication | `code/02_hdfs_ingestion.sh` |
| 3 | PySpark RDD MapReduce audit + DataFrame cleaning & Parquet export | `code/03_spark_cleaning.py` |
| 4 | 3 Spark SQL queries (Q1–Q3) + 3 HiveQL queries (Q4–Q6) | `code/04_spark_sql_analysis.py`, `code/05_export_hive_data.sh` |
| 5 | MongoDB load + 3 aggregation queries | `code/07_mongodb_load.py`, `code/08_mongodb_queries.js` |
| 6a | Time-split regression: LinearRegression vs RandomForest | `code/09_supervised_regression.py` |
| 6b | K-Means (80/20 train/test, held-out silhouette) | `code/10_kmeans_clustering.py` |
| 7 | Kafka KRaft dual topics, AMIS live poller, replay, Spark Streaming | `code/11_kafka_setup.sh`, `code/11_kafka_producer.py`, `code/11b_spark_streaming_consumer.py` |
| 8–9 | Export dashboard data, generate visuals, launch Streamlit UI | `code/11c_export_dashboard_data.py`, `code/12b_generate_visuals.py`, `dashboard/app.py` |

### Streaming — two topics, strictly separated

- **`amis-official-updates`** — live deduplicated `amis.pk` portal polls (SHA-256 fingerprints) and manual auction-lot submissions from Streamlit. Off-season polls honestly report `NO_NEW_OFFICIAL_MANGO_REPORT` while showing the latest historical rate (2026-10-20).
- **`mango-replay-demo`** — 160 genuine historical AMIS daily Mango observations × 3 authentic quote states (`MIN_QUOTE`, `FQP_MODAL`, `MAX_QUOTE`) = 480 persisted events. Explicitly labelled **Historical Replay (Not Live Auction)**.

---

## How to Run

```bash
pip install -r requirements.txt
source code/env.sh
ensure_services

# Stage 0 & 1: verify versions, fetch AMIS data, audit (>=500k rows)
bash code/00_environment_check.sh
python3 -u code/01_fetch_amis_data.py
python3 code/01b_audit_raw_data.py --min-records 500000

# Stage 2 & 3: HDFS ingestion + PySpark cleaning
bash code/02_hdfs_ingestion.sh
spark-submit code/03_spark_cleaning.py

# Stage 4 & 5: Spark SQL + Hive + MongoDB
spark-submit code/04_spark_sql_analysis.py
bash code/05_export_hive_data.sh
python3 code/07_mongodb_load.py
mongosh --quiet code/08_mongodb_queries.js

# Stage 6: MLlib models
spark-submit --driver-memory 4g --master "local[4]" code/09_supervised_regression.py
spark-submit --driver-memory 2g code/10_kmeans_clustering.py

# Stage 7: Kafka + streaming
bash code/11_kafka_setup.sh
python3 code/11_kafka_producer.py --mode amis_live
python3 code/11_kafka_producer.py --mode replay --limit 160 --interval 0.02 --intraday-ticks
spark-submit --driver-memory 2g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
    code/11b_spark_streaming_consumer.py --mode batch_verify

# Stage 8 & 9: dashboard data, visuals, Streamlit UI
python3 code/11c_export_dashboard_data.py
python3 code/12b_generate_visuals.py
streamlit run dashboard/app.py
```

Or run the whole verified pipeline end to end with one command:

```bash
bash code/13_run_pipeline.sh --skip-fetch
```

**Just the dashboard?** Open `dashboard/Mango_Mandi_Dashboard-Pro.html` in a browser — fully self-contained, no install and no internet needed. Or run the Streamlit app with `streamlit run dashboard/app.py`.

---

## Screenshots

| | |
|---|---|
| ![Dataset audit](screenshots/02_amis_dataset_audit.png) | ![Spark SQL](screenshots/07_spark_sql_q1_q3.png) |
| ![Hive queries](screenshots/08_hive_q4_q6.png) | ![Kafka producer](screenshots/12_kafka_kraft_and_producer.png) |

All 15 pipeline screenshots are in [`screenshots/`](screenshots/).

---

## Data Transparency Notes

- Punjab wholesale rates on AMIS are reported in **PKR / 100 kg**; Spark converts to PKR/kg only when `unit == 'PKR/100kg'`.
- Unreported arrival `Quantity` (`"-"`, 513,389 rows) is preserved as SQL `NULL`, never coerced to `0`.
- 187 clerical typos rejected (184 generic + 3 Mango-only) → 577,722 clean rows.
- Live WSL runs use `/user/$USER/bigdata_project`; terminal screenshots sanitise usernames to `/user/ubuntu`.
- Full audit trail: [`problem_notes.md`](problem_notes.md), [`output/metrics/`](output/metrics/).

## Academic Integrity & AI Assistance Disclosure

All quantitative outputs, HDFS block evidence, Spark SQL/HiveQL query CSVs, MongoDB aggregations, MLlib metrics, dual-topic Kafka streaming persistence, and terminal screenshots are produced from genuine pipeline execution on official AMIS Punjab records (<http://www.amis.pk>). AI coding assistance was used to scaffold Python/PySpark/ReportLab scripts and dashboard styling; the team reviewed, adapted, executed, and verified every stage locally on WSL Ubuntu.

## License

MIT — see [LICENSE](LICENSE).
