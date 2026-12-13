-- Q2 (part 1): Do commercial hosts (5+ listings) concentrate in high-crime
-- areas? Listing counts by host type within each crime-density quartile.
CREATE OR REPLACE VIEW gold.v_host_type_concentration_by_crime_quartile AS
SELECT
    crime_density_quartile,
    SUM(listing_count)                                                   AS listings,
    SUM(commercial_listing_count)                                        AS commercial_listings,
    SUM(individual_listing_count)                                        AS individual_listings,
    ROUND(CAST(SUM(commercial_listing_count) AS DOUBLE)
          / SUM(listing_count), 4)                                       AS commercial_share
FROM gold.neighbourhood_stats
WHERE listing_count > 0
GROUP BY crime_density_quartile
