-- ============================================================================
-- Spark SQL Q2: Monthly and Yearly Mango Price Evolution Across Harvest Seasons
-- Answers Analytical Question 2
-- ============================================================================
SELECT
    year,
    month,
    season,
    COUNT(*) AS observations,
    COUNT(DISTINCT market) AS active_markets,
    ROUND(AVG(fqp_per_kg), 2) AS avg_fqp_per_kg,
    ROUND(MIN(min_price_per_kg), 2) AS min_per_kg,
    ROUND(MAX(max_price_per_kg), 2) AS max_per_kg
FROM mango_prices
WHERE fqp_per_kg IS NOT NULL
GROUP BY year, month, season
ORDER BY year ASC, month ASC;