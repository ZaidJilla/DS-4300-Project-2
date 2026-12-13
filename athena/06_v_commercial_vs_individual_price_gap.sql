-- Q2 (part 3): Same-neighbourhood comparison. One row per neighbourhood where
-- both commercial and individual hosts have at least 5 priced listings, with
-- the price gap (commercial minus individual) and the crime density.
CREATE OR REPLACE VIEW gold.v_commercial_vs_individual_price_gap AS
SELECT
    c.neighbourhood,
    c.borough,
    c.crime_density_quartile,
    c.complaints_per_sqkm,
    c.priced_listing_count                    AS commercial_priced_listings,
    i.priced_listing_count                    AS individual_priced_listings,
    c.median_price                            AS commercial_median_price,
    i.median_price                            AS individual_median_price,
    ROUND(c.median_price - i.median_price, 2) AS price_gap
FROM gold.host_type_by_neighbourhood c
JOIN gold.host_type_by_neighbourhood i
  ON c.neighbourhood_key = i.neighbourhood_key
WHERE c.host_type = 'commercial'
  AND i.host_type = 'individual'
  AND c.priced_listing_count >= 5
  AND i.priced_listing_count >= 5
