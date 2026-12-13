-- Q1: One-row summary: how strongly does neighbourhood median price move with
-- complaint density (Pearson correlation, -1 to 1)? Correlation is not cause:
-- dense central neighbourhoods are both busy and expensive.
CREATE OR REPLACE VIEW gold.v_price_crime_correlation AS
SELECT
    COUNT(*)                                          AS neighbourhoods,
    ROUND(CORR(median_price, complaints_per_sqkm), 3) AS price_vs_complaint_density,
    ROUND(CORR(median_price, felonies_per_sqkm), 3)   AS price_vs_felony_density
FROM gold.neighbourhood_stats
WHERE priced_listing_count >= 10
