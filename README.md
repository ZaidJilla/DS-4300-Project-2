# DS 4300 Project 2: ELT Time

Team: Jack Senders & Zaid Jilla. Due Dec 14, 2026 @ 11:59 pm EST.

An ELT pipeline that joins NYC Airbnb listings to NYPD crime data and asks whether
prices and host types follow crime. MySQL and MongoDB are the source systems,
S3 (Floci) holds the bronze/silver/gold layers, Spark writes Iceberg tables,
and Athena serves the answers.

```
 MySQL  (listings, complaints) ─┐                                   ┌─ Athena saved queries
                                ├─> extract ─> S3 raw/ ─> Spark ─> Iceberg silver ─> Spark ─> Iceberg gold ─┤   (Glue catalog)
 MongoDB (neighbourhoods) ──────┘   (bronze)     clean               integrate                  └─ validation
```

## Quick start

```bash
# 1. put the three data files in databases/ (see "Getting the data")
# 2. run everything
docker compose up --build
```

`docker compose up` starts MySQL, MongoDB and Floci (a local AWS emulator for S3, Glue
and Athena), then the `pipeline` container runs every step in order and exits. Watch it
with `docker logs -f p2-pipeline`; it ends with `[pipeline] DONE`. From a clean start
(`docker compose down -v`) with the images already built, a full run took about 2.5 minutes
(151 s) on a laptop. The first run also builds the Spark image, which takes longer. Rerun just the pipeline with `docker compose run --rm pipeline`.

Requires Docker Desktop. Floci needs the Docker socket (mounted in `docker-compose.yml`)
because it runs Athena's DuckDB engine as a sidecar container.

| Service | Port | Notes |
|---|---|---|
| MySQL | 3307 | root / `ds4300`, database `nycdata` |
| MongoDB | 27018 | database `nycdata` |
| Floci (S3, Glue, Athena) | 4566 | any credentials; account id `000000000000` |

Connect DataGrip to MySQL and MongoDB with the ports above to browse the source systems.

## Getting the data

The raw files are large and stay out of git (`databases/` is gitignored). Put these three
files in `databases/` before running:

| File | Source |
|---|---|
| `listings.csv` | Inside Airbnb, New York City, listings summary: https://insideairbnb.com/get-the-data/ |
| `neighbourhoods.geojson` | Inside Airbnb, New York City, same page |
| `NYPD_Complaint*.csv` | NYC Open Data, "NYPD Complaint Data Current (Year To Date)". Our copy is `NYPD_Complaint_Data_Current_(Year_To_Date)_20261130.csv` |

The pipeline stops with a clear message if a file is missing. The expected counts for our
snapshot are in `sources/baseline_counts.json`; a different snapshot has different counts
but the pipeline checks itself against whatever it loaded.

## Data link

Shared data folder (open to course staff): https://drive.google.com/drive/folders/1iW9n0fUb0ZRKFg6IMab3qSWBylFtcKvX?usp=sharing

Download the three files from it and put them in `databases/`.

## Step 1: Plan

**Datasets** (project option 6, short-term rentals, NYC)
1. Inside Airbnb `listings.csv`
2. Inside Airbnb `neighbourhoods.geojson`
3. NYPD complaint data, 2026 year to date (the third dataset)

**Third dataset and join keys**

| Join | Key |
|---|---|
| listings -> neighbourhoods | normalized neighbourhood name (`neighbourhood_key`) |
| complaints -> neighbourhoods | point in polygon: the complaint's latitude/longitude against the neighbourhood boundary |

NYPD reports by precinct, but every complaint row carries coordinates, so placing each
complaint inside an Airbnb neighbourhood polygon avoids a precinct-to-neighbourhood crosswalk.

**Business questions** (both need all three datasets)
1. Are Airbnb prices accurately reflecting the crime per area?
2. Do commercial hosts (multiple listings) concentrate in high-crime-density neighbourhoods, and do they price differently than single-listing hosts in the same neighbourhood?

**Definitions used throughout**
- *Crime density*: 2026 complaints per square km of neighbourhood (area computed in a metric projection, EPSG:32618).
- *Crime density quartile*: neighbourhoods ranked into four groups; 4 is the most crime per sq km.
- *Commercial host*: 5 or more listings. *Individual*: exactly 1. *Ambiguous*: 2 to 4, kept but excluded from the comparison so the two groups stay clear.
- Listings without a price (about 35%) stay in the data, flagged `has_price = false`, and are excluded from every price figure.

## Step 2: Source systems

| Dataset | System | Rows/docs | Why |
|---|---|---|---|
| listings | MySQL | 29,918 | Flat, fixed columns, one row per listing: a relational table fits and is easy to inspect with SQL |
| complaints | MySQL | 427,038 | Same shape: flat, fixed columns, large, and SQL-friendly for counting and filtering |
| neighbourhoods | MongoDB | 233 | GeoJSON features with nested properties and arrays of coordinate rings: a document store keeps that structure without forcing it into columns |

Counts are recorded by `sources/load_sources.py` into `sources/baseline_counts.json`.
Loads replace rather than append, so reruns cannot duplicate rows.

## Step 3: Extract and load to bronze

`extract/extract_to_bronze.py` copies each dataset out of its source system with no
transformation to `s3://ds4300-p2/raw/<dataset>/<date_loaded>/`:

| Dataset | File | Format |
|---|---|---|
| listings, complaints | `<dataset>.parquet` | Parquet, so MySQL's column types survive into Spark |
| neighbourhoods | `neighbourhoods.jsonl` | JSON Lines, kept nested for Step 4 to flatten |

Each dataset also gets a `_manifest.json` with the source system, extract time (UTC), file
names, row count, the Step 2 baseline, and whether they match. The script aborts if any
count differs from the baseline (all three matched).

**Idempotent:** every run writes to fixed object keys inside the day's prefix, so running
twice on the same day overwrites rather than duplicates. Verified: a second run left every
count unchanged.

## Step 4: Clean (Spark -> Iceberg silver)

`spark/jobs/bronze_to_silver.py` reads the raw files with Spark and writes four Iceberg
tables in the `silver` Glue database, with explicit types on every column.

| Table | One row is | Rows |
|---|---|---|
| `silver.listings` | one Airbnb listing | 29,918 |
| `silver.complaints` | one 2026 NYPD complaint with usable coordinates | 416,068 |
| `silver.neighbourhoods` | one neighbourhood: WKT boundary and area in sq km | 230 |
| `silver.neighbourhood_rings` | one polygon ring of a neighbourhood (child table from exploding the coordinate arrays) | 233 |

**Cleaning applied**
- Flattened the GeoJSON properties into columns and exploded the coordinate arrays into the rings child table.
- Join keys: neighbourhood names are trimmed, internal whitespace collapsed, and lower-cased (`neighbourhood_key`). No diacritics or leading zeros occur in this snapshot (checked: all 233 names are plain ASCII with no stray whitespace), so those steps do nothing here; the key function would still handle spacing and case changes in a newer export.
- Complaint dates arrive as `M/d/yyyy` text and are parsed to dates.
- Repaired 7 self-intersecting boundary polygons so point-in-polygon is reliable.

**Duplicates and removals** (from `reports/cleaning_report.json`)

| Dataset | Duplicates removed | Other removals |
|---|---|---|
| listings | 0 (deduped on `id`) | none; 10,512 rows have no price and are flagged, not removed |
| complaints | 0 (deduped on complaint id) | 10,965 dated outside 2026 (the file includes older incidents reported this year); 5 with coordinates outside NYC |
| neighbourhoods | 0 | 3 names are split across two features each (Bayswater, City Island, Howard Beach); merged into one multi-part geometry rather than dropping one part |

## Step 5: Integrate (Spark -> Iceberg gold)

`spark/jobs/silver_to_gold.py` joins the three datasets and writes three gold tables.

| Table | One row is | Rows |
|---|---|---|
| `gold.complaints_located` | one complaint, with the neighbourhood it falls inside (null if none) | 416,068 |
| `gold.neighbourhood_stats` | one neighbourhood: listing supply, prices and 2026 crime figures side by side | 230 |
| `gold.host_type_by_neighbourhood` | one neighbourhood and host type (commercial/individual/ambiguous): that group's listing count and prices, beside the neighbourhood's crime density | 548 |

**Rows that fail to join**

| Join | Unmatched | Hypothesis |
|---|---|---|
| listings -> neighbourhoods | 0 of 29,918 listings; 7 of 230 neighbourhoods have no listings | Both come from the same Inside Airbnb snapshot, so every listing name matches. Neighbourhoods with no listings are places with a published boundary but nobody lists (parks, industrial land, tiny areas) |
| complaints -> neighbourhoods | 5,360 of 416,068 complaints (1.3%) fall in no polygon; 0 neighbourhoods have no complaints | Inside Airbnb draws neighbourhoods from the residential street grid, so water, large parks, airports and cemeteries sit in gaps between polygons; NYPD also snaps some coordinates to block centres that can land just outside a boundary |

Full numbers: `reports/integration_report.json` in the lake bucket.

## Step 6: Validation

`validation/validate.py` runs 28 checks and writes `docs/validation_report.json` (all pass).

| Dataset | Source | Bronze | Silver | Gold | Difference explained by |
|---|---|---|---|---|---|
| listings | 29,918 | 29,918 | 29,918 | 29,918 | none lost |
| complaints | 427,038 | 427,038 | 416,068 | 416,068 | 10,965 outside 2026 + 5 bad coordinates; gold keeps all silver rows |
| neighbourhoods | 233 | 233 | 230 | 230 | 3 split names merged |

- Every silver difference is checked as arithmetic against the cleaning report (for complaints, 427,038 - 0 - 10,965 - 5 = 416,068).
- Gold neither loses nor invents rows: listing counts across `neighbourhood_stats` and `host_type_by_neighbourhood` both sum to 29,918, and 410,708 matched complaints equal the sum of `complaint_count`.
- Join keys are non-null and unique in every silver and gold table. `complaints_located.neighbourhood_key` is null for exactly the 5,360 complaints outside every polygon, checked against the integration report.
- No orphans: every complaint, listing, ring and host-type group points at a real neighbourhood.
- **Hand trace** of three records (a commercial listing, a felony complaint, Howard Beach through the merge) from source to gold: `docs/hand_trace.md`, generated by `validation/trace_records.py`.
- **`docker compose up` runs everything**, verified from a clean `docker compose down -v`, and rerunning gives identical counts.

## Step 7: Serve via Athena

The gold tables are registered as Iceberg tables in the Glue Data Catalog (database `gold`).
`athena/*.sql` holds six queries; `athena/create_views.py` saves each as an Athena saved
query (and submits it as a `CREATE VIEW`) and runs it. Floci accepts `CREATE VIEW` but does
not keep the view, so locally the saved queries are what persist; on real AWS the same SQL
creates real views.

| Saved query | Answers |
|---|---|
| `v_price_vs_crime_by_neighbourhood` | Q1: per-neighbourhood price next to crime density |
| `v_price_by_crime_quartile` | Q1: price by crime-density quartile |
| `v_price_crime_correlation` | Q1: correlation of price with complaint and felony density |
| `v_host_type_concentration_by_crime_quartile` | Q2: where commercial hosts concentrate |
| `v_host_type_price_by_crime_quartile` | Q2: host-type prices within each quartile |
| `v_commercial_vs_individual_price_gap` | Q2: commercial vs individual price inside the same neighbourhood |

## Results

**Q1: Are prices reflecting crime per area?** Prices are higher where crime density is higher, but this is not evidence that prices price in crime.

| Crime density quartile | Neighbourhoods | Listings | Avg neighbourhood median price | Avg complaints per sq km |
|---|---|---|---|---|
| 1 (lowest) | 10 | 408 | $142.40 | 143 |
| 2 | 44 | 2,986 | $138.53 | 309 |
| 3 | 54 | 8,191 | $155.76 | 734 |
| 4 (highest) | 47 | 17,938 | $254.49 | 2,128 |

The correlation between neighbourhood median price and complaint density is 0.46 (0.48 for felonies) across the 155 neighbourhoods with at least 10 priced listings. Dense, central areas such as Theater District and Flatiron are both busy (many complaints per sq km) and expensive. Complaints per sq km measures how much happens in an area, not risk to a resident or guest, so a positive link says more about location than about pricing for safety.

**Q2: Do commercial hosts concentrate in high-crime-density neighbourhoods?** Yes.

| Crime density quartile | Listings | Commercial listings | Commercial share |
|---|---|---|---|
| 1 | 604 | 75 | 12.4% |
| 2 | 3,070 | 637 | 20.8% |
| 3 | 8,211 | 2,145 | 26.1% |
| 4 | 18,033 | 7,949 | 44.1% |

**Do they price differently than single-listing hosts in the same neighbourhood?** Mostly lower. Across the 90 neighbourhoods where both groups have at least 5 priced listings, commercial hosts have the lower median price in 66, and the median gap is -$51.80. Examples: Bedford-Stuyvesant $65 commercial vs $185.50 individual; Astoria $69 vs $147; Bushwick $69 vs $157. Comparing quartile averages instead would suggest the opposite in quartile 4 (commercial about $293 vs individual about $205), because commercial listings there are weighted toward expensive Manhattan neighbourhoods. The same-neighbourhood comparison is the right one for this question.

## Limitations
- Crime is 2026 year to date (file dated 2026-11-30) against a single listings snapshot; the periods are close but not identical.
- Density is per area, not per resident or per visitor.
- About 35% of listings have no price and are excluded from price figures.
- The commercial/individual cutoff (5+ listings) is a judgment call; hosts with 2 to 4 listings are left out of the comparison.
- 1.3% of complaints fall outside every neighbourhood polygon and are not counted in any neighbourhood.

## Repo layout
```
docker-compose.yml        MySQL, MongoDB, Floci, and the pipeline container
databases/                raw input files (gitignored; see "Getting the data")
sources/                  Step 2: load_sources.py, baseline_counts.json
extract/                  Step 3: extract_to_bronze.py
spark/                    Dockerfile, Spark config, jobs/bronze_to_silver.py, jobs/silver_to_gold.py
  init/                   bootstrap_lake.sh, run_pipeline.sh (the docker compose up entrypoint)
validation/               Step 6: validate.py, trace_records.py
athena/                   Step 7: the six queries and create_views.py
docs/                     validation_report.json, hand_trace.md
```
