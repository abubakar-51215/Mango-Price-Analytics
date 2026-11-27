-- ============================================================================
-- Spark SQL Q3: Price Variability & Intra-Day Spread by Market and Variety
-- Answers Analytical Question 3
-- ============================================================================
SELECT
    mango_variety,
    market,
    COUNT(*) AS observations,
    ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
    ROUND(STDDEV_SAMP(fqp_per_kg), 2) AS std_fqp_per_kg,
    ROUND((STDDEV_SAMP(fqp_per_kg) / AVG(fqp_per_kg)) * 100.0, 2) AS cv_pct,
    ROUND(AVG(price_spread_per_kg), 2) AS avg_daily_spread_per_kg,
    ROUND(AVG(spread_pct), 2) AS avg_spread_pct
FROM mango_prices
WHERE fqp_per_kg IS NOT NULL AND fqp_per_kg > 0
GROUP BY mango_variety, market
HAVING COUNT(*) >= 25
ORDER BY cv_pct DESC, avg_daily_spread_per_kg DESC
LIMIT 20;