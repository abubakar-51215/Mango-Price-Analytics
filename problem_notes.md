# Problem Notes & Source Audit — Big Data Project (CS-323 / CS323L)

## 1. Instructor Approval & Scope
- **Course:** CS-323 / CS323L Big Data Analytics (Air University Multan Campus)
- **Instructor:** Mr. Abdul Ghani (approved agriculture/mandi wholesale analytics dataset)
- **Project Display Title:** `Big Data Project` (Submission ID: `CS323L_Project_Group_233534`)
- **Primary Analytical Focus:** Official Pakistani Mango Varieties (`Chaunsa`, `Anwar Ratol`, `Sindhri`, `Dusehri`, `Mango Desi`, `Malda`, `Saharni`) across Punjab mandis.
- **Big Data Scale Rationale:** Because Mangoes are seasonal (May–October) in Pakistan, exactly **6 genuine year-round AMIS Punjab crops** (`Tomato`, `Onion`, `Brinjal`, `Green Chilli`, `Cabbage`, `Cauliflower`) are retained alongside the 7 Mango commodities in the raw lake (`577,909` raw rows / `72.61 MB`) and Stage 6(a) multi-commodity model to surpass `500,000` genuine official rows with zero synthetic duplication.
- **Big Data 5Vs Summary:** **Volume** (`577,909` rows, `72.61 MB`), **Velocity** (daily bulletins + Kafka KRaft dual-topic streaming), **Variety** (`13` crops, `7` Mango varieties, CSV/Parquet/MongoDB JSON), **Veracity** (`187` typos removed, `513,389` `NULL` quantities preserved, `PKR/100kg` to `PKR/kg`), **Value** (cross-mandi price discovery, seasonal planning, volatility & MLlib forecasting).

## 2. Official AMIS Punjab Schema & Data Quality Decisions
- **Source Portal:** Agriculture Marketing Information Service, Punjab (`http://www.amis.pk`)
- **Pre-Cleaning Raw HDFS Size & Count:** `577,909` data rows (`577,910` lines incl. header), `72.61 MB` (`76,137,468` bytes), `1` HDFS block (`RF=1`, `HEALTHY`).
- **Reported Unit & Normalization:** Punjab wholesale rates on AMIS are reported in `PKR / 100 kg`. Spark (`code/03_spark_cleaning.py`) converts `min_price`, `max_price`, and `fqp` by dividing by `100.0` ONLY when `unit == 'PKR/100kg'`.
- **Rule-Wise Veracity Breakdown (Audit 184 vs Spark 187 Reconciliation):**
  - `min_price < 500` PKR/100kg: `76` rows
  - `max_price > 60000` PKR/100kg: `83` rows
  - `max_price / min_price > 5.0`: `47` rows
  - `min_price > max_price`: `0` rows
  - Generic union (`184` clerical typos) + `3` extra Mango-specific rows (`Mango min_price < 1500` not caught by `<500`; total Mango `<1500` = `24`) = **`187` total rejected rows** → `577,722` clean all-crop rows (`126,543` Mango rows across `122` mandis).
- **Missing Arrival Quantity Rule:** Unreported `Quantity` (`"-"`) in AMIS tables (`513,389` rows) is strictly preserved as SQL `NULL` (never coerced to `0`).
- **Rolling Window Terminology:** In `code/09_supervised_regression.py`, `rowsBetween(-7, -1)` computes the rolling mean/std over the **previous 7 trading observations** per `(market, commodity_id)` (not fixed calendar days, since markets report on active trading days).
- **Username & Path Sanitation:** Live cluster runs execute under local WSL user paths (e.g., `/user/abubakar/bigdata_project`), whereas anonymized terminal screenshots (`screenshots/01..15`) sanitize local usernames to `/user/ubuntu`.

## 3. Dual-Topic Kafka Streaming & Live Modes (Stage 7)
1. **`amis-official-updates` (`AMIS_OFFICIAL_POLL` & `MANUAL_OBSERVED_AUCTION`):** Live `amis.pk` polling uses SHA-256 deduplication fingerprints (`output/streaming/amis_seen_fingerprints.json`) so repeated polls only publish new/changed rates, and accurately reports `NO_NEW_OFFICIAL_MANGO_REPORT` off-season while keeping the latest historical Mango rate (`2026-10-20`) visible. Manual auction entries from Streamlit publish strictly to this Kafka topic and pass through Spark Structured Streaming (`code/11b_spark_streaming_consumer.py`) to HDFS Parquet + MongoDB.
2. **`mango-replay-demo` (`AMIS_DAILY_REPLAY`):** Streams genuine historical AMIS Mango observations chronologically (`160` observations × `3` genuine quote states `MIN_QUOTE`, `FQP_MODAL`, `MAX_QUOTE` = `480` persisted streaming events) — clearly labeled **Historical Replay (Not Live Auction)**.
