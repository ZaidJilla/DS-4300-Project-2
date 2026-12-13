# Hand trace: three records from source to curated

## Record 1: a listing from a commercial host (MySQL -> gold)

Chosen rule: the lowest listing id whose host has 5 or more listings and which has a price. That is listing **10452**.

**Source: MySQL `nycdata.listings`**

| id | name | host_id | neighbourhood | price | calculated_host_listings_count |
|---|---|---|---|---|---|
| 10452 | Radiant Oasis  B&B Style room | 35935 | Bedford-Stuyvesant | 69.0 | 6 |

**Bronze: `raw/listings/<date>/listings.parquet` (same values, no typing yet)**

| id | name | host_id | neighbourhood | price | calculated_host_listings_count |
|---|---|---|---|---|---|
| 10452 | Radiant Oasis  B&B Style room | 35935 | Bedford-Stuyvesant | 69.0 | 6 |

**Silver: `silver.listings` (typed; key normalized; host type derived)**

| id | name | host_id | neighbourhood | price | calculated_host_listings_count | neighbourhood_key | host_type | has_price |
|---|---|---|---|---|---|---|---|---|
| 10452 | Radiant Oasis  B&B Style room | 35935 | Bedford-Stuyvesant | 69.00 | 6 | bedford-stuyvesant | commercial | True |

**Gold: `gold.neighbourhood_stats` (this listing is one of `listing_count`)**

| neighbourhood | listing_count | commercial_listing_count | median_price | complaint_count | complaints_per_sqkm | crime_density_quartile |
|---|---|---|---|---|---|---|
| Bedford-Stuyvesant | 2012 | 486 | 147.0 | 11203 | 1391.89 | 4 |

**Gold: `gold.host_type_by_neighbourhood` (this listing is one of the commercial group)**

| neighbourhood | host_type | listing_count | priced_listing_count | median_price |
|---|---|---|---|---|
| Bedford-Stuyvesant | commercial | 486 | 409 | 65.0 |

## Record 2: a felony complaint (MySQL -> gold)

Chosen rule: the lowest complaint id that is a felony and falls inside a neighbourhood. That is complaint **316906736**.

**Source: MySQL `nycdata.complaints`**

| CMPLNT_NUM | CMPLNT_FR_DT | BORO_NM | ADDR_PCT_CD | LAW_CAT_CD | Latitude | Longitude |
|---|---|---|---|---|---|---|
| 316906736 | 1/15/2026 | BRONX | 44 | FELONY | 40.833088 | -73.916306 |

**Bronze: `raw/complaints/<date>/complaints.parquet` (date is still text)**

| CMPLNT_NUM | CMPLNT_FR_DT | BORO_NM | ADDR_PCT_CD | LAW_CAT_CD | Latitude | Longitude |
|---|---|---|---|---|---|---|
| 316906736 | 1/15/2026 | BRONX | 44 | FELONY | 40.833088 | -73.916306 |

**Silver: `silver.complaints` (date parsed, coordinates validated, felony flag)**

| complaint_id | complaint_date | borough | precinct | offense_level | latitude | longitude | is_felony |
|---|---|---|---|---|---|---|---|
| 316906736 | 2026-01-15 | BRONX | 44 | FELONY | 40.833088 | -73.916306 | True |

**Gold: `gold.complaints_located` (point-in-polygon assigned a neighbourhood)**

| complaint_id | latitude | longitude | neighbourhood_key | matched_neighbourhood |
|---|---|---|---|---|
| 316906736 | 40.833088 | -73.916306 | concourse village | True |

**Gold: `gold.neighbourhood_stats` (this complaint is one of `complaint_count`, and one of `felony_count`)**

| neighbourhood | complaint_count | felony_count | area_sqkm | complaints_per_sqkm |
|---|---|---|---|---|
| Concourse Village | 2366 | 783 | 1.2790249183861215 | 1849.85 |

## Record 3: Howard Beach, a neighbourhood stored as two features (MongoDB -> gold)

Chosen because it exercises the merge: the source holds two documents for one neighbourhood name.

**Source: MongoDB `nycdata.neighbourhoods` (documents with this name)**

| neighbourhood | borough | geometry_type | polygons |
|---|---|---|---|
| Howard Beach | Queens | MultiPolygon | 1 |
| Howard Beach | Queens | MultiPolygon | 1 |

**Bronze: `raw/neighbourhoods/<date>/neighbourhoods.jsonl`**

| neighbourhood | geometry_type | polygons |
|---|---|---|
| Howard Beach | MultiPolygon | 1 |
| Howard Beach | MultiPolygon | 1 |

**Silver: `silver.neighbourhoods` (the features merged into one row, area in sq km)**

| neighbourhood | borough | neighbourhood_key | area_sqkm | source_feature_count | geometry_repaired |
|---|---|---|---|---|---|
| Howard Beach | Queens | howard beach | 5.809178551600834 | 2 | False |

**Silver: `silver.neighbourhood_rings` (child table: one row per ring)**

| neighbourhood | rings |
|---|---|
| Howard Beach | 2 |

**Gold: `gold.neighbourhood_stats` (the row listings and complaints join to)**

| neighbourhood | area_sqkm | listing_count | median_price | complaint_count | complaints_per_sqkm | crime_density_quartile |
|---|---|---|---|---|---|---|
| Howard Beach | 5.809178551600834 | 29 | 147.0 | 856 | 147.35 | 1 |

