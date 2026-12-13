-- Q2 (part 2): Do commercial hosts price differently than individual hosts?
-- Compared inside each crime quartile, using only neighbourhood/host-type
-- groups with at least 5 priced listings. avg_median_price is weighted by
-- priced listings.
CREATE OR REPLACE VIEW gold.v_host_type_price_by_crime_quartile AS
SELECT
    crime_density_quartile,
    host_type,
    COUNT(*)                                                         AS neighbourhoods,
    SUM(priced_listing_count)                                        AS priced_listings,
    ROUND(SUM(median_price * priced_listing_count)
          / SUM(priced_listing_count), 2)                            AS avg_median_price
FROM gold.host_type_by_neighbourhood
WHERE priced_listing_count >= 5
GROUP BY crime_density_quartile, host_type
