# 5-Minute Recorded Video & Live Viva Guide — Big Data Project

## Recording Rules (CS-323 / CS323L)
- **Maximum Length:** 5 minutes (target **4:30 – 4:50** to avoid rushing).
- **Deadline:** Upload `CS323L_Project_Group_233534.mp4` alongside `.zip` and `.pdf` on Google Classroom (GCR) by **Sunday, 13 December 2026**.
- **Mandatory Participation:** Every group member (**Abubakar 233534**, **Ahmad Alam 233566**, **M Umer 233538**) must speak clearly over live screen recording explaining their declared contribution.

---

## Speaker Script & Time Allocation (4 min 45 sec)

### Part 1: Abubakar (233534 — Group Leader) [0:00 – 1:35]
- **0:00–0:30:** Introduce **Big Data Project** (CS-323 / CS323L, Air University Multan Campus, Instructor Mr. Abdul Ghani), written approval for AMIS Punjab, problem statement, and Q1–Q3.
- **0:30–1:05:** Show `logs/01_dataset_audit.log` & `code/01b_audit_raw_data.py` — explain `577,909` raw AMIS records (`72.61 MB`, 7 Mango varieties + 6 year-round crops), rule-wise filtering (`184` generic + `3` Mango-only = `187` typos dropped -> `577,722` clean), and why `513,389` `arrival_quantity` values stay SQL `NULL`.
- **1:05–1:35:** Show Stage 2 HDFS (`screenshots/03_hdfs_raw_upload.png`, `04_hdfs_blocks_replication.png`: `1` healthy block, `RF=1`) and Stage 3 PySpark RDD + DataFrame cleaning (`code/03_spark_cleaning.py`).

### Part 2: Ahmad Alam (233566 — Member 2) [1:35 – 3:10]
- **1:35–2:15:** Show Stage 4 Spark SQL (`Q1–Q3`) and Hive 4.0.1 Beeline (`Q4–Q6`) CSV results (`output/sql_results/hive/q4_market_premium.csv`, `q5_seasonal_varieties.csv`, `q6_market_volatility.csv`, `screenshots/08_hive_q4_q6.png`).
- **2:15–2:40:** Show Stage 5 MongoDB 8.0.4 (`code/07_mongodb_load.py`, `code/08_mongodb_queries.js`), explaining why flexible document storage fits nested mandi observations and aggregation pipelines without rigid joins.
- **2:40–3:10:** Explain Stage 6(a) Supervised Regression (`code/09_supervised_regression.py`): chronological cutoff `2025-12-22`, backward `lag(1)` + **7-observation** rolling window, and why `LinearRegression` (`R²=0.9054`, `MAE Rs 10.81/kg`) outperforms bounded `RandomForest` (`R²=0.6973`, `MAE Rs 24.13/kg`) on rising 2026 Mango prices.

### Part 3: M Umer (233538 — Member 3) [3:10 – 4:45]
- **3:10–3:40:** Explain Stage 6(b) Unsupervised K-Means (`code/10_kmeans_clustering.py`, `screenshots/11_mllib_kmeans_clustering.png`): `80/20` train/test market split (`95`/`22`), `k=2` selected strictly on training data (`Train Sil = 0.4576`), evaluated once on untouched test (`Held-Out Test Sil = 0.3486`, `Full = 0.4678`), interpreting modest-to-moderate separation between producing/mid-value (`44`) and regional/premium hubs (`73`).
- **3:40–4:15:** Show Stage 7 Dual-Topic Kafka KRaft + Spark Structured Streaming (`amis-official-updates` + `mango-replay-demo`), clarifying SHA-256 deduplicated AMIS polling and `160 × 3 = 480` quote-state replay persistence into HDFS Parquet + MongoDB.
- **4:15–4:45:** Demo Streamlit (`streamlit run dashboard/app.py`) and interactive HTML (`dashboard/Mango_Mandi_Dashboard-Pro.html`) following the **Live-First flow**: **Open Dashboard -> Show Live Mandi -> Submit Auction (`Add Live Auction`) -> Show Kafka Event (`amis-official-updates`) -> Show Updated Live Chart (strictly separated from AMIS history) -> Switch to Historical Analytics (Global Filters + Mandi &times; Month Heatmap) -> Demonstrate ML Results**, plus Day/Night toggle and 1-line insight captions.

---

## Live Viva Quick-Fire Prep Checklist
1. **Why is HDFS replication factor 1?** Single DataNode WSL setup; cannot physically replicate 3× across 1 node.
2. **Are Kafka's 480 events 480 independent mandi auctions?** No — they are `160` genuine AMIS daily Mango observations emitted across `3` authentic quote states (`MIN_QUOTE`, `FQP_MODAL`, `MAX_QUOTE`) on `mango-replay-demo`, strictly separated from `amis-official-updates` and manual observed lots. Also remember the `Latest / Replay Rate` card shows replayed historical AMIS observations, not a live second-by-second auction feed.
3. **Why does K-Means show Train `0.4576`, Test `0.3486`, and Full `0.4678`?** To prevent test-set model-selection leakage, `k` (`k=2`) was selected strictly on the `95` training markets (`0.4576`), then evaluated once on the `22` untouched held-out test markets (`0.3486`); `0.4678` is the full 117-market clustering reference used to assign all mandis on the dashboard map.
4. **Why does Streamlit Auction Form publish to Kafka only?** So every observed event passes cleanly through Kafka -> Spark Structured Streaming validation -> HDFS Parquet + MongoDB without bypassing the streaming pipeline.
5. **Why does the report say 124 markets, the dashboard show 122 mandis, and K-Means cluster 117 mandis?** All figures come from exact cleaning scopes: `124` total AMIS Punjab markets span all `13` commodities (`577,722` clean rows), `122` distinct markets report Mango prices (`126,543` clean Mango rows across `7` varieties), and `117` Mango mandis meet the `>= 20` observations stability threshold required for K-Means clustering (`95` train / `22` held-out test).
