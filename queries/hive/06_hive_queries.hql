-- ============================================================================
-- Stage 4 (Part 2): Apache Hive Database, External Table & HiveQL Q4-Q6
-- ============================================================================
SET mapreduce.framework.name=local;
SET hive.exec.mode.local.auto=true;
SET hive.exec.mode.local.auto.inputbytes.max=268435456;
SET hive.exec.mode.local.auto.input.files.max=50;
SET hive.auto.convert.join=false;

CREATE DATABASE IF NOT EXISTS bigdata_project_db
LOCATION 'hdfs://localhost:9000/user/REPLACE_WITH_WSL_USERNAME/bigdata_project/hive_warehouse';
USE bigdata_project_db;

DROP TABLE IF EXISTS mango_prices_hive;

CREATE EXTERNAL TABLE mango_prices_hive (
    obs_date STRING,
    province STRING,
    district STRING,
    market STRING,
    commodity STRING,
    mango_variety STRING,
    min_price_per_kg DOUBLE,
    max_price_per_kg DOUBLE,
    fqp_per_kg DOUBLE,
    price_spread_per_kg DOUBLE,
    spread_pct DOUBLE,
    arrival_quantity DOUBLE,
    unit STRING,
    year INT,
    month INT,
    season STRING
)
STORED AS PARQUET
LOCATION 'hdfs://localhost:9000/user/REPLACE_WITH_WSL_USERNAME/bigdata_project/hive_data/mango_prices_flat';

-- ----------------------------------------------------------------------------
-- QUERY 4 (HiveQL Q4): Top 15 Punjab Mandis Ranked by Provincial Price Premium
-- Answers Analytical Question 1
-- ----------------------------------------------------------------------------
SELECT
    market,
    district,
    COUNT(*) AS total_reports,
    ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
    ROUND(AVG(AVG(fqp_per_kg)) OVER (), 2) AS punjab_market_mean_kg,
    ROUND(((AVG(fqp_per_kg) - AVG(AVG(fqp_per_kg)) OVER ()) / AVG(AVG(fqp_per_kg)) OVER ()) * 100.0, 2) AS pct_vs_punjab_avg
FROM mango_prices_hive
WHERE fqp_per_kg IS NOT NULL
GROUP BY market, district
HAVING COUNT(*) >= 80
ORDER BY avg_fqp_per_kg DESC
LIMIT 15;

-- ----------------------------------------------------------------------------
-- QUERY 5 (HiveQL Q5): Harvest Season Price Comparison by Mango Variety
-- Answers Analytical Question 2
-- ----------------------------------------------------------------------------
SELECT
    mango_variety,
    season,
    COUNT(*) AS observations,
    ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
    ROUND(MIN(min_price_per_kg), 2) AS min_kg,
    ROUND(MAX(max_price_per_kg), 2) AS max_kg
FROM mango_prices_hive
WHERE fqp_per_kg IS NOT NULL
GROUP BY mango_variety, season
ORDER BY mango_variety ASC, avg_fqp_per_kg DESC;

-- ----------------------------------------------------------------------------
-- QUERY 6 (HiveQL Q6): Top 15 Volatile Mandis by Intra-Day Spread & StdDev
-- Answers Analytical Question 3
-- ----------------------------------------------------------------------------
SELECT
    market,
    mango_variety,
    COUNT(*) AS observations,
    ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
    ROUND(STDDEV_SAMP(fqp_per_kg), 2) AS price_stddev_kg,
    ROUND(AVG(price_spread_per_kg), 2) AS avg_intraday_spread_kg,
    ROUND(AVG(spread_pct), 2) AS avg_spread_pct
FROM mango_prices_hive
WHERE fqp_per_kg IS NOT NULL
GROUP BY market, mango_variety
HAVING COUNT(*) >= 30
ORDER BY price_stddev_kg DESC, avg_spread_pct DESC
LIMIT 15;
