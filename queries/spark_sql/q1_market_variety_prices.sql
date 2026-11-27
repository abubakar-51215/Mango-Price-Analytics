-- ============================================================================
-- Spark SQL Q1: Highest and Lowest Average Wholesale Prices by Market & Variety
-- Answers Analytical Question 1
-- ============================================================================
WITH market_variety AS (
    SELECT
        mango_variety,
        market,
        district,
        COUNT(*) AS observations,
        ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
        ROUND(MIN(min_price_per_kg), 2) AS min_observed_per_kg,
        ROUND(MAX(max_price_per_kg), 2) AS max_observed_per_kg
    FROM mango_prices
    WHERE fqp_per_kg IS NOT NULL
    GROUP BY mango_variety, market, district
    HAVING COUNT(*) >= 15
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY mango_variety ORDER BY avg_fqp_per_kg DESC) AS rn_high,
        ROW_NUMBER() OVER (PARTITION BY mango_variety ORDER BY avg_fqp_per_kg ASC) AS rn_low
    FROM market_variety
)
SELECT
    mango_variety,
    market,
    district,
    observations,
    avg_fqp_per_kg,
    min_observed_per_kg,
    max_observed_per_kg,
    CASE WHEN rn_high <= 2 THEN 'TOP_HIGHEST' ELSE 'TOP_LOWEST' END AS price_tier
FROM ranked
WHERE rn_high <= 2 OR rn_low <= 2
ORDER BY mango_variety, avg_fqp_per_kg DESC;