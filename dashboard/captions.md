# Dashboard Chart Insight Captions

Every visual deliverable in `dashboard/` carries a concise one-line insight caption summarizing what the chart shows and which analytical question or stage it supports.

---

## 1. Executive 6-Panel Dashboard (`dashboard/13_dashboard.png`)

**Overall Insight:** Across `126,543` clean AMIS Punjab Mango records (`2020–2026`), distant consumer mandis and premium cultivars (`Chaunsa`) command sustained price premiums while linear lag models (`R² = 0.905`) extrapolate post-2025 price inflation more accurately than tree ensembles.

- **Panel 1 — Live / AMIS Replay Ticker (`mango-replay-demo · Chaunsa`):** Replayed historical Chaunsa wholesale quotes oscillate around a mean of **Rs 323.5/kg** (`480` Kafka-persisted events across `MIN_QUOTE`, `FQP_MODAL`, and `MAX_QUOTE`), strictly separated from live auction feeds.
- **Panel 2 — Q1: Top 10 Highest-Priced Mandis (`PKR/kg`):** Distant northern and central consumer mandis (`Farooqabad` at **Rs 224.62/kg**, `Shakargarh` at **Rs 204/kg**, `Narowal` at **Rs 201/kg**) consistently average above southern producing-belt markets.
- **Panel 3 — Variety Wholesale Benchmark (`Mean PKR/kg`):** `Chaunsa` (**Rs 168.60/kg**), `Sindhri` (**Rs 167.79/kg**), and `Anwar Ratol` (**Rs 162.35/kg**) lead Punjab wholesale pricing, while `Mango Desi` averages lowest at **Rs 78.54/kg**.
- **Panel 4 — Q2: Multi-Year Price Evolution by Variety (`2020–2026`):** Wholesale rates across all four flagship varieties climbed sharply after `2021`, with `Chaunsa` and `Anwar Ratol` surpassing **Rs 260/kg** in `2026`.
- **Panel 5 — Q3 & K-Means Clustering (`k = 2`, Test Silhouette `0.349`, Full `0.468`):** `K-Means` (`k = 2`) separates `73` high-price regional hub mandis (**Rs 147.51/kg** mean) from `44` producing-belt & mid-value mandis (**Rs 138.79/kg** mean) with modest-to-moderate cluster overlap.
- **Panel 6 — MLlib Time-Split Holdout (`LR R² = 0.905` vs `RF R² = 0.697`):** On unseen `2026` Mango dates, `LinearRegression` (**MAE Rs 10.81/kg**) tracks the upward price shift along `y = x`, whereas `RandomForestRegressor` (**MAE Rs 24.13/kg**) flattens near pre-2026 tree ceilings (~Rs 250/kg).

---

## 2. Report Chart 1 (`dashboard/report_chart1_trends_markets.png`)

- **Left Panel — Q1: Highest vs Lowest Priced Punjab Mango Mandis:** Among mandis with at least `30` observations, `Farooqabad` (**Rs 225/kg**) averages more than double producing-belt `AhmadPurEast` (**Rs 96/kg**), demonstrating strong transport and regional demand premiums.
- **Right Panel — Q2: Annual Wholesale Mango Price Trajectory by Variety:** Mean Punjab Mango prices more than doubled between `2021` (**Rs 93.73/kg**) and `2026` (**Rs 205.02/kg**), led by steep late-period gains in `Anwar Ratol` and `Chaunsa`.

---

## 3. Report Chart 2 (`dashboard/report_chart2_volatility_ml.png`)

- **Left Panel — Q3 & K-Means (`k = 2`, Test Sil = `0.349`, Full = `0.468`):** Regional hub mandis cluster at higher mean prices and higher standard deviations (`Lahore`, `Farooqabad`), while producing-belt mandis (`SadiqAbad`) exhibit tighter price dispersion.
- **Right Panel — MLlib Time-Split Holdout (`LR R² = 0.905` vs `RF R² = 0.697`):** Chronological holdout testing confirms `LinearRegression` (`MAE = 10.8`) generalizes across rising `2026` rates while `RandomForest` (`MAE = 24.1`) caps predictions near its training ceiling.

---

## 4. Interactive Dashboards (`dashboard/Mango_Mandi_Dashboard-Pro.html` & `code/12_streamlit_dashboard.py`)

- **Interactive HTML (`dashboard/Mango_Mandi_Dashboard-Pro.html`):** Every SVG chart across all four views (`Live`, `Prices`, `Smart analysis`, `Data & system`) renders a dynamic one-line insight caption that updates live with the active mandi, variety, year, month, and stream filters in both English and Urdu.
- **Streamlit App (`code/12_streamlit_dashboard.py`):** Renders interactive Plotly charts across Live Stream, Historical Analytics (Q1–Q3), MLlib Models, and Pipeline Health tabs, each paired with a one-line analytical caption.
