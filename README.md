# 🥭 Mango Price Analytics — Pakistan Mango Mandi Analytics & Live Monitor

**CS-323 / CS323L Big Data Analytics — End-to-End Semester Project**  
**Track:** Approved AMIS Mandi — Agricultural Wholesale Market Analytics (AMIS Punjab)  
**Topic:** Pakistan Official Wholesale Agricultural Market Analytics & Live Price Streaming (AMIS Punjab — Primary Focus: Mango Varieties)

[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)](https://www.python.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.67.0-red?logo=streamlit)](https://streamlit.io/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0.1-orange?logo=apachespark)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9-black?logo=apachekafka)](https://kafka.apache.org/)
[![MongoDB](https://img.shields.io/badge/MongoDB-8.0.4-green?logo=mongodb)](https://www.mongodb.com/)
[![Hive](https://img.shields.io/badge/Apache%20Hive-4.0.1-yellow)](https://hive.apache.org/)
[![Hadoop](https://img.shields.io/badge/Hadoop%20HDFS-3.4.2-yellow?logo=apachehadoop)](https://hadoop.apache.org/)

> **Interactive Pro Dashboard:** Live at [https://mango-price-analytics.vercel.app/#view=live](https://mango-price-analytics.vercel.app/#view=live) or open [`dashboard/Mango_Mandi_Dashboard-Pro.html`](dashboard/Mango_Mandi_Dashboard-Pro.html) directly in any browser (Day/Night theme, English/Urdu, fully offline, hand-drawn SVG charts, zero external requests), or launch the Streamlit UI via `streamlit run code/12_streamlit_dashboard.py`.

![Dashboard preview](dashboard/13_dashboard.png)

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

**Three Core Analytical Questions:**

1. **Q1 — Market & Variety Extremes:** Which Punjab wholesale markets report the highest and lowest average prices across official Mango varieties?
2. **Q2 — Seasonal & Multi-Year Evolution:** How do Mango wholesale rates change across harvest months, seasons, and multi-year horizons?
3. **Q3 — Volatility & Spread:** Which Punjab markets and Mango varieties experience the sharpest price fluctuations and intra-day spreads?

**Key Numbers**

| Metric | Verified Result |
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
- **Visualisation:** Streamlit `1.67.0` (`code/12_streamlit_dashboard.py`) + Plotly `7.1.0` + standalone Pro HTML dashboard (`dashboard/Mango_Mandi_Dashboard-Pro.html` with Day/Night theme, English/Urdu, hand-drawn SVG charts, and 1-line insight caption under every chart; captions documented in [`dashboard/captions.md`](dashboard/captions.md))

---

## Project Structure

```text
CS323L_Project_Group_233534/
├── README.md
├── problem_notes.md                      # Source audit & data-quality decisions
├── requirements.txt                      # Python package dependencies
├── code/                                 # Runnable pipeline scripts & notebook (00..17 + env.sh)
│   ├── 00_CS323L_End_to_End_Pipeline.ipynb
│   ├── 00_environment_check.sh
│   ├── 01_fetch_amis_data.py
│   ├── 01b_audit_raw_data.py
│   ├── 02_hdfs_ingestion.sh
│   ├── 03_spark_cleaning.py
│   ├── 04_spark_sql_analysis.py          # Spark SQL Queries Q1-Q3
│   ├── 05_export_hive_data.sh
│   ├── 06_hive_queries.hql               # HiveQL Queries Q4-Q6
│   ├── 07_mongodb_load.py
│   ├── 08_mongodb_queries.js             # MongoDB 3 Aggregation Queries
│   ├── 09_supervised_regression.py
│   ├── 10_kmeans_clustering.py
│   ├── 11_kafka_setup.sh
│   ├── 11_kafka_producer.py
│   ├── 11b_spark_streaming_consumer.py
│   ├── 11c_export_dashboard_data.py
│   ├── 12_streamlit_dashboard.py         # Streamlit dashboard
│   ├── 12b_generate_visuals.py
│   ├── 13_run_pipeline.sh                # Full end-to-end runner
│   ├── 14_generate_ieee_report.py
│   ├── 14_generate_report_pdf.py
│   ├── 14b_export_pdf_word.ps1
│   ├── 16_package_submission.py
│   ├── 17_generate_notebook.py
│   └── env.sh
├── queries/                              # Spark SQL (Q1-Q3), HiveQL (Q4-Q6) & MongoDB query files
│   ├── spark_sql/
│   ├── hive/
│   └── mongodb/
├── dashboard/
│   ├── Mango_Mandi_Dashboard-Pro.html    # Standalone interactive HTML dashboard (Day/Night + EN/UR)
│   ├── captions.md                       # 1-line insight captions for every dashboard chart
│   ├── 13_dashboard.png                  # 6-panel executive showcase
│   ├── report_chart1_trends_markets.png
│   └── report_chart2_volatility_ml.png
├── data_sample/
│   └── amis_punjab_sample.csv            # Genuine stratified AMIS sample (2.95 MB <= 5 MB)
├── output/
│   ├── dashboard/dashboard_data.json
│   ├── metrics/                          # Stage 1..7 verified JSON evidence
│   ├── sql_results/hive/                 # q4_market_premium, q5_seasonal_varieties, q6_market_volatility
│   ├── sql_results/spark_sql/            # q1..q3 CSV outputs
│   └── streaming/                        # AMIS poller status & persisted replay events (JSONL)
├── report/
│   ├── CS323L_Project_Group_233534.pdf   # Strict 2-page A4 academic report
│   ├── CS323L_Project_Group_233534.docx  # Word source of the 2-page report
│   ├── fig1_pipeline.png
│   ├── fig2_variety_trends.png
│   └── fig3_ml_holdout.png
```

> Full raw datasets (`data/raw/`) and Spark model directories (`models/`) are stored locally / in HDFS and excluded from the submission ZIP per guideline.

---

## Stage 4: Query-to-Question Mapping (3 Spark SQL + 3 HiveQL)

All six queries run on the same cleaned Parquet dataset produced in Stage 3 (`126,543` Mango rows) and save verified CSV results under `output/sql_results/`:

| Query ID | Engine | Source Script | Analytical Focus | Maps To Question | Output CSV |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Q1** | Spark SQL | `code/04_spark_sql_analysis.py` | Highest & lowest priced Punjab mandis per Mango variety | **Question 1** (Market & variety extremes) | `output/sql_results/spark_sql/q1_market_variety_prices.csv` |
| **Q2** | Spark SQL | `code/04_spark_sql_analysis.py` | Monthly & multi-year Mango price evolution (2020–2026) | **Question 2** (Seasonal & multi-year evolution) | `output/sql_results/spark_sql/q2_monthly_yearly_trends.csv` |
| **Q3** | Spark SQL | `code/04_spark_sql_analysis.py` | Price volatility, standard deviation & intra-day spread by market | **Question 3** (Volatility & spread) | `output/sql_results/spark_sql/q3_price_volatility.csv` |
| **Q4** | HiveQL (Beeline) | `code/06_hive_queries.hql` | Top 15 Punjab mandis ranked by provincial price premium | **Question 1** (Market & variety extremes) | `output/sql_results/hive/q4_market_premium.csv` |
| **Q5** | HiveQL (Beeline) | `code/06_hive_queries.hql` | Harvest season price comparison across all 7 Mango varieties | **Question 2** (Seasonal & multi-year evolution) | `output/sql_results/hive/q5_seasonal_varieties.csv` |
| **Q6** | HiveQL (Beeline) | `code/06_hive_queries.hql` | Top 15 volatile mandis by price StdDev & intra-day spread % | **Question 3** (Volatility & spread) | `output/sql_results/hive/q6_market_volatility.csv` |

---

## Stage 5: NoSQL Justification (MongoDB Document Model)

MongoDB (`8.0.4`) was chosen over a graph or rigid relational store because each AMIS mandi observation is a self-contained record with nested `location` (`province`, `district`, `market`), `commodity` (`name`, `variety`), `temporal` (`date`, `year`, `month`, `season`), and `prices` (`min_kg`, `max_kg`, `fqp_kg`, `spread_pct`) attributes alongside an optional `arrival_quantity` field that is `null` in `513,389` rows (`88.84%`). A document schema stores these heterogeneous crop records and streaming events without sparse nullable columns or multi-table joins, while native MongoDB aggregation pipelines (`code/08_mongodb_queries.js`) compute market benchmarks, variety averages, and yearly comparisons directly over the `mango_prices`, `market_summaries`, and `commodity_overview` collections.

---

## Pipeline — Stages 0–9

| Stage | What happens | Entry point |
|---|---|---|
| 0 | Environment & version check | `code/00_environment_check.sh` |
| 1 | Fetch genuine AMIS Punjab records + 6-check audit (≥500k rows) | `code/01_fetch_amis_data.py`, `code/01b_audit_raw_data.py` |
| 2 | Ingest untouched raw CSV into HDFS, verify blocks/replication | `code/02_hdfs_ingestion.sh` |
| 3 | PySpark RDD MapReduce audit + DataFrame cleaning & Parquet export | `code/03_spark_cleaning.py` |
| 4 | 3 Spark SQL queries (Q1–Q3) + 3 HiveQL queries (Q4–Q6) | `code/04_spark_sql_analysis.py`, `code/05_export_hive_data.sh`, `code/06_hive_queries.hql` |
| 5 | MongoDB load + 3 aggregation queries | `code/07_mongodb_load.py`, `code/08_mongodb_queries.js` |
| 6a | Time-split regression: LinearRegression vs RandomForest | `code/09_supervised_regression.py` |
| 6b | K-Means (80/20 train/test, held-out silhouette) | `code/10_kmeans_clustering.py` |
| 7 | Kafka KRaft dual topics, AMIS live poller, replay, Spark Streaming | `code/11_kafka_setup.sh`, `code/11_kafka_producer.py`, `code/11b_spark_streaming_consumer.py` |
| 8–9 | Export dashboard data, generate visuals, launch Streamlit UI | `code/11c_export_dashboard_data.py`, `code/12b_generate_visuals.py`, `code/12_streamlit_dashboard.py` |

### Streaming — Two Topics, Strictly Separated

- **`amis-official-updates`** — live deduplicated `amis.pk` portal polls (SHA-256 fingerprints) and manual auction-lot submissions from Streamlit. Off-season polls honestly report `NO_NEW_OFFICIAL_MANGO_REPORT` while showing the latest historical rate (`2026-10-20`).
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
streamlit run code/12_streamlit_dashboard.py
```

Or run the whole verified pipeline end to end with one command:

```bash
bash code/13_run_pipeline.sh --skip-fetch
```

**Just the dashboard?** Open [`dashboard/Mango_Mandi_Dashboard-Pro.html`](dashboard/Mango_Mandi_Dashboard-Pro.html) in a browser — fully self-contained, no install and no internet needed. Or run the Streamlit app with `streamlit run code/12_streamlit_dashboard.py`.

---

## Submission Deliverables & Live Viva (GCR)

For final submission on **Google Classroom (GCR)**, upload all three required files separately:
1. **`CS323L_Project_Group_233534.zip`** — Complete code, `queries/`, dashboards + [`dashboard/captions.md`](dashboard/captions.md), `data_sample/` (`2.95 MB <= 5 MB`), verified JSON/CSV outputs, and report copy.
2. **`CS323L_Project_Group_233534.pdf`** — Separate upload of the strict 2-page A4 report (`report/CS323L_Project_Group_233534.pdf`).
3. **`CS323L_Project_Group_233534.mp4`** — Separate screen-recorded explanation video (maximum **5 minutes**) where **every group member** (`Abubakar`, `Ahmad Alam`, `M Umer`) narrates their declared stages live.

**Live Demonstration & Viva:** All group members must attend the in-lab live demonstration and individual viva to run the pipeline live and explain/modify their respective stages.

---

## Verified Dashboard & Execution Evidence

![Executive 6-Panel Dashboard](dashboard/13_dashboard.png)

All stage execution evidence is saved directly from live WSL runs under [`output/metrics/`](output/metrics/) (including HDFS block/fsck verification in `02_hdfs_evidence.json`), [`output/sql_results/`](output/sql_results/), and [`output/streaming/`](output/streaming/).

---

## Data Transparency Notes

- Punjab wholesale rates on AMIS are reported in **PKR / 100 kg**; Spark converts to PKR/kg only when `unit == 'PKR/100kg'`.
- Unreported arrival `Quantity` (`"-"`, 513,389 rows) is preserved as SQL `NULL`, never coerced to `0`.
- 187 clerical typos rejected (184 generic + 3 Mango-only) → 577,722 clean rows.
- Live WSL runs use `/user/$USER/bigdata_project` (e.g., `/user/abubakar/bigdata_project`).
- Full audit trail: [`problem_notes.md`](problem_notes.md), [`output/metrics/`](output/metrics/).

## Academic Integrity & AI Assistance Disclosure

All quantitative outputs, HDFS block evidence, Spark SQL/HiveQL query CSVs, MongoDB aggregations, MLlib metrics, and dual-topic Kafka streaming persistence are produced from genuine pipeline execution on official AMIS Punjab records (<http://www.amis.pk>). Note: `code/00_CS323L_End_to_End_Pipeline.ipynb` bundles the exact runnable stage commands with captured execution logs (cells display `[ ]` rather than live Jupyter kernel execution numbers); the full pipeline runs live via `bash code/13_run_pipeline.sh --skip-fetch`. AI coding assistants (**Claude** and **Gemini**) were used to scaffold pipeline scripts, dashboard layouts, and report formatting; the team reviewed, adapted, executed, and verified every stage locally on WSL Ubuntu. Submitted for academic evaluation in CS-323 / CS323L at Air University Multan Campus.
