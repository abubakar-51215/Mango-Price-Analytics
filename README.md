# Big Data Project

**CS-323 / CS323L Big Data Analytics — End-to-End Semester Project**  
**Track:** Custom Approved Track — Agricultural Wholesale Market Analytics (AMIS Punjab)  
**Topic:** Pakistan Official Wholesale Agricultural Market Analytics & Live Price Streaming (AMIS Punjab — Primary Focus: Mango Varieties)

**University & Campus:** Air University Multan Campus — Department of Computer Science  
**Course & Section:** CS-323 / CS323L Big Data Analytics (BSCS-B)  
**Instructor:** Mr. Abdul Ghani (Written Approval Granted for Non-List AMIS Punjab Dataset)  
**Submission Archive:** `CS323L_Project_Group_233534.zip`  
**2-Page Academic Report:** `CS323L_Project_Group_233534.pdf`

> **Live dashboard:** 🚀 [https://mangomandi.vercel.app](https://mangomandi.vercel.app) — the Pro dashboard (`dashboard/Mango_Mandi_Dashboard-Pro.html`, also served as `index.html`): Day/Night theme, English/Urdu, fully offline, hand-drawn SVG charts, no external requests.

---

## Group Members & Stage Ownership

| Role | Name | Registration No. | Primary Stage & Viva Ownership |
| :--- | :--- | :--- | :--- |
| **Group Leader** | **Abubakar** | `233534` | **Stages 1–3:** AMIS Data Acquisition, 6-Check Audit, HDFS Ingestion (`577,909` raw rows / `72.61 MB`), PySpark RDD + DataFrame Cleaning (`577,722` clean rows) |
| **Member 2** | **Ahmad Alam** | `233566` | **Stages 4–6a:** 3 Spark SQL Queries (`Q1–Q3`), 3 HiveQL Beeline Queries (`Q4–Q6` CSVs), MongoDB Modeling & 3 Aggregations, Time-Split MLlib Regression (`LinearRegression` vs `RandomForestRegressor`, 7-observation backward lags) |
| **Member 3** | **M Umer** | `233538` | **Stages 6b–9:** K-Means (`80/20` Train/Test Split, Held-Out Silhouette), Dual-Topic Kafka KRaft + Spark Streaming, Interactive Day/Night BI Dashboards (`app.py`, `Mango_Mandi_Dashboard-Pro.html`), Strict 2-Page PDF & Integration |

---

## 1. Problem Framing, Analytical Questions & Data Transparency (Stage 1)

Agricultural wholesalers, orchard growers, and mandi traders across Punjab rely on fragmented daily wholesale bulletins from the Punjab Agriculture Marketing Information Service (**AMIS**, `http://www.amis.pk`), making cross-market comparison, seasonal planning, and volatility analysis difficult without a unified distributed analytics pipeline.

**Three Core Analytical Questions:**
1. **Q1 (Market & Variety Extremes):** Which Punjab wholesale markets report the highest and lowest average prices across official Mango varieties?
2. **Q2 (Seasonal & Multi-Year Evolution):** How do Mango wholesale rates change across harvest months, seasons, and multi-year horizons?
3. **Q3 (Volatility & Spread):** Which Punjab markets and Mango varieties experience the sharpest price fluctuations and intra-day spreads?

**Big Data 5Vs Justification:**
- **Volume:** `577,909` genuine official AMIS Punjab rows (`72.61 MB` CSV) stored in HDFS (`126,580` Mango + `6` year-round crops to surpass `500,000` real rows without synthetic duplication).
- **Velocity:** Daily/weekly AMIS bulletins combined with real-time Apache Kafka KRaft dual-topic streaming (`amis-official-updates` + `mango-replay-demo`) and Spark Structured Streaming.
- **Variety:** Multi-crop records (`13` commodities, `7` Mango varieties), nested JSON/MongoDB documents, Parquet columnar tables, and `MIN_QUOTE`/`FQP_MODAL`/`MAX_QUOTE` quote states.
- **Veracity:** Automated 6-check audit and PySpark cleaning: `187` clerical price typos removed (`184` generic + `3` Mango `<1500` PKR/100kg), `PKR/100kg` normalized to `PKR/kg`, and `513,389` missing arrival quantities strictly preserved as SQL `NULL`.
- **Value:** Actionable decision intelligence for growers and mandi traders: cross-mandi price premiums, seasonal dips/peaks, volatility risk, and 2026 price forecasting.

**Strict Data Provenance & Streaming Path Separation:**
- **Raw Lake & Non-Mango Crops:** `577,909` genuine AMIS records (`72.61 MB` CSV) across `124` Punjab mandis, including `7` official Mango varieties (`126,580` raw / `126,543` clean) plus `6` year-round Punjab crops (`Tomato`, `Onion`, `Brinjal`, `Green Chilli`, `Cabbage`, `Cauliflower`). `187` clerical typos (`184` generic + `3` Mango-only `<1500` PKR/100kg) are filtered cleanly.
- **Kafka Topic 1 — `amis-official-updates`:** Receives live deduplicated `amis.pk` portal updates (`AMIS_OFFICIAL_POLL`, using SHA-256 fingerprints) and completed auction lot submissions (`MANUAL_OBSERVED_AUCTION` published from Streamlit **strictly to Kafka** -> Spark Structured Streaming -> HDFS + MongoDB). Off-season polls honestly report `NO_NEW_OFFICIAL_MANGO_REPORT` while displaying the latest historical AMIS Mango report (`2026-10-20`).
- **Kafka Topic 2 — `mango-replay-demo`:** Streams `160` genuine historical AMIS daily Mango observations across `3` authentic quote states each (`MIN_QUOTE`, `FQP_MODAL`, `MAX_QUOTE` = `480` persisted events) — explicitly labeled **Historical Replay (Not Live Auction)**.
- **Note on HDFS Paths:** Live WSL execution uses `/user/$USER/bigdata_project` (recorded in metrics JSONs), while terminal screenshots in `screenshots/` sanitize personal usernames to `/user/ubuntu`.

---

## 2. Native WSL Ubuntu Technology Stack (Zero Docker)

- **Hadoop / HDFS:** `3.4.2` (single-DataNode WSL cluster, replication factor `1`, `1` block)
- **Apache Spark & Spark MLlib:** `4.0.1` (`Scala 2.13.16`, `Java 17.0.20`, `spark-sql-kafka-0-10_2.13:4.0.1`, Python requirements in `requirements.txt`)
- **Apache Hive:** `4.0.1` (Embedded Derby Metastore + Beeline JDBC, outputting `q4_market_premium.csv`, `q5_seasonal_varieties.csv`, `q6_market_volatility.csv`)
- **MongoDB & Mongosh:** `8.0.4` / `2.3.8` (`bigdata_project`: `mango_prices`, `market_summaries`, `commodity_overview`, `live_price_events`, `latest_market_rates`)
- **Apache Kafka:** `3.9.0` (KRaft single-broker mode, dual topics, zero ZooKeeper, zero Docker)
- **Visualization:** `Streamlit 1.67.0` + `Plotly 7.1.0` + standalone HTML (`dashboard/Mango_Mandi_Dashboard-Pro.html` with Day/Night theme, English/Urdu i18n, and mandatory 1-line insight captions per chart)

---

## 3. Folder Structure

```text
BigDataProject/
├── README.md
├── problem_notes.md
├── VIDEO_AND_VIVA_GUIDE.md
├── requirements.txt                    # Python package dependencies
├── CS323L_Project_Group_233534.pdf     # Strict 2-page A4 report (11 pt body, <=14 pt headings)
├── code/                               # Runnable pipeline scripts (00..17 + env.sh)
├── queries/
│   ├── spark_sql/                      # q1..q3 .sql files
│   ├── hive/                           # 06_hive_queries.hql
│   └── mongodb/                        # 08_mongodb_queries.js
├── data_sample/                        # <= 5 MB genuine stratified AMIS sample (2.95 MB)
├── dashboard/
│   ├── app.py                          # Streamlit Midnight-Violet / Pearl-Light dashboard
│   ├── Mango_Mandi_Dashboard-Pro.html  # Final standalone interactive HTML dashboard (Day/Night + EN/UR)
│   ├── index.html                      # Same as Pro dashboard — served at / on Vercel
│   ├── 13_dashboard.png                # 6-panel executive showcase PNG
│   ├── report_chart1_trends_markets.png
│   ├── report_chart2_volatility_ml.png
│   └── vercel.json                     # Serves index.html at /
├── output/
│   ├── sql_results/hive/               # q4_market_premium.csv, q5_seasonal_varieties.csv, q6_market_volatility.csv
│   ├── sql_results/spark_sql/          # q1..q3 CSV outputs
│   ├── metrics/                        # Stage 1..7 verified JSON evidence
│   └── streaming/                      # AMIS poller status & persisted replay events JSONL
├── screenshots/                        # 15 sanitized Ubuntu Linux terminal PNGs (14 GNOME Terminal + 1 dashboard preview)
└── report/                             # Strict 2-page A4 academic PDF report
```

*(Full raw datasets in `data/raw/` and Spark model directories in `models/` are stored locally / in HDFS and excluded from the submission ZIP per guideline.)*

---

## 4. Step-by-Step Reproducibility Instructions (Run From Terminal)

```bash
pip install -r requirements.txt
cd <extracted_project_dir>   # e.g., cd ~/BigDataProject
source code/env.sh
ensure_services

# Stage 0 & 1: Verify Versions, Extract Genuine AMIS Punjab Records & Audit (>=500k rows)
bash code/00_environment_check.sh
python3 -u code/01_fetch_amis_data.py
python3 code/01b_audit_raw_data.py --min-records 500000

# Stage 2: Ingest Untouched Raw CSV into HDFS & Verify Blocks/Replication
bash code/02_hdfs_ingestion.sh

# Stage 3: PySpark RDD MapReduce Audit + DataFrame Cleaning & Parquet Export
spark-submit code/03_spark_cleaning.py

# Stage 4: Execute 3 Spark SQL Queries (Q1-Q3) & 3 Apache HiveQL Queries (Q4-Q6 + CSV Exports)
spark-submit code/04_spark_sql_analysis.py
bash code/05_export_hive_data.sh

# Stage 5: Load MongoDB Collections & Execute 3 Aggregation Queries
python3 code/07_mongodb_load.py
mongosh --quiet code/08_mongodb_queries.js

# Stage 6: Train & Evaluate Spark MLlib Models (Time-Split Regression + 80/20 K-Means)
spark-submit --driver-memory 4g --master "local[4]" code/09_supervised_regression.py
spark-submit --driver-memory 2g code/10_kmeans_clustering.py

# Stage 7: Apache Kafka KRaft Dual Topics, AMIS Live Poller, Replay & Spark Streaming
bash code/11_kafka_setup.sh
python3 code/11_kafka_producer.py --mode amis_live
python3 code/11_kafka_producer.py --mode replay --limit 160 --interval 0.02 --intraday-ticks
spark-submit --driver-memory 2g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
    code/11b_spark_streaming_consumer.py --mode batch_verify

# Optional continuous live streaming ingestion (run alongside scheduled poller / UI auction form):
# python3 code/11_kafka_producer.py --mode amis_live --loop --poll-interval 3600 &
# spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 code/11b_spark_streaming_consumer.py --mode continuous

# Stage 8 & 9: Export Dashboard Data, Generate Visuals, Launch Interactive Streamlit UI
python3 code/11c_export_dashboard_data.py
python3 code/12b_generate_visuals.py
streamlit run dashboard/app.py
```

Or run the entire verified pipeline end-to-end with one command:
```bash
bash code/13_run_pipeline.sh --skip-fetch
```

---

## 5. Academic Integrity & AI Assistance Disclosure

All quantitative outputs, HDFS block evidence, Spark SQL/HiveQL query CSVs, MongoDB aggregations, MLlib metrics (`LinearRegression` & `RandomForestRegressor` over backward 7-observation windows; 80/20 train/test `K-Means`), dual-topic Kafka streaming persistence, and terminal screenshots are produced from genuine pipeline execution on official AMIS Punjab records (`http://www.amis.pk`). AI coding assistance was used to scaffold Python/PySpark/ReportLab scripts and dashboard styling; the team reviewed, adapted, executed, and verified every stage locally on WSL Ubuntu.
