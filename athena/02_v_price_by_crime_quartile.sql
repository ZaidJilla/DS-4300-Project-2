-- Q1: Roll the neighbourhoods up by crime-density quartile (4 = most crime
-- per sq km). avg_neighbourhood_median_price weights each neighbourhood's
-- median by its number of priced listings.
CREATE OR REPLACE VIEW gold.v_price_by_crime_quartile AS
SELECT
    crime_density_quartile,
    COUNT(*)                                                         AS neighbourhoods,
    SUM(listing_count)                                               AS listings,
    ROUND(SUM(median_price * priced_listing_count)
          / SUM(priced_listing_count), 2)                            AS avg_neighbourhood_median_price,
    ROUND(AVG(complaints_per_sqkm), 1)                               AS avg_complaints_per_sqkm
FROM gold.neighbourhood_stats
WHERE priced_listing_count >= 10
GROUP BY crime_density_quartile
