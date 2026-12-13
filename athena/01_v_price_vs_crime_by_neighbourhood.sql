-- Q1: Are Airbnb prices reflecting crime per area?
-- One row per neighbourhood with at least 10 priced listings: its median
-- listing price beside its 2026 complaint density.
CREATE OR REPLACE VIEW gold.v_price_vs_crime_by_neighbourhood AS
SELECT
    neighbourhood,
    borough,
    listing_count,
    priced_listing_count,
    median_price,
    complaint_count,
    complaints_per_sqkm,
    felonies_per_sqkm,
    crime_density_quartile
FROM gold.neighbourhood_stats
WHERE priced_listing_count >= 10
