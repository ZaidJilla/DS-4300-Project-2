# DS 4300 Project 2: ELT Time

Due Dec 14, 2026 @ 11:59 pm EST (no late submissions). Team: Jack & Zaid.

## Step 1: Plan

**Datasets (option 6, short-term rentals, NYC)**
1. Inside Airbnb `listings.csv` (NYC)
2. Inside Airbnb `neighbourhoods.geojson` (NYC)
3. NYPD crime statistics (https://www.nyc.gov/site/nypd/stats/crime-statistics/citywide-crime-stats.page)

**Third dataset join key (TODO: confirm)**
NYPD reports by precinct, Airbnb by neighbourhood. Options: (a) point-in-polygon of listing lat/long against NYPD precinct boundaries (needs precinct geojson), or (b) a neighbourhood-to-precinct crosswalk. Record the final choice here.

**Business questions**
1. Are Airbnb prices accurately reflecting crime per area?
2. Do commercial hosts (multiple listings) concentrate in high-crime-density neighborhoods, and do they price differently than single-listing hosts in the same neighborhood?

**Pipeline configuration (initial)**
Sources (MySQL + MongoDB, browsed in DataGrip) -> extract script -> S3 `raw/` (bronze) -> Spark clean -> Iceberg (silver) -> Spark integrate -> Iceberg curated (gold) -> Glue Catalog -> Athena views. All orchestrated by `docker compose up`.

## Step 2: Source systems
Tooling: DataGrip is the client for both systems. Both run in docker compose (MySQL on port 3307, MongoDB on 27018) and are bootstrapped on `up`.
- [ ] listings.csv -> MySQL (flat, tabular, SQL). Reason: TODO
- [ ] neighbourhoods.geojson -> MongoDB (nested JSON/arrays, document model). Reason: TODO
- [ ] NYPD crime data -> MySQL (tabular counts by precinct/offense). Reason: TODO
- [ ] Baseline row/doc counts recorded (table below)

| Dataset | System | Count |
|---|---|---|
| listings | MySQL | |
| neighbourhoods | MongoDB | |
| nypd_crime | MySQL | |

## Step 3: Extract and load to Bronze
- [ ] Repeatable extract script (no transformation)
- [ ] Write to `s3://<bucket>/raw/<dataset>/<date_loaded>/`
- [ ] Manifest per dataset (source system, extract time, file names, row counts)
- [ ] Counts match Step 2
- [ ] Idempotent: same-day rerun overwrites the date partition, no duplicates

## Step 4: Clean (Spark -> Iceberg)
- [ ] Read raw from S3 with Spark
- [ ] Explicit schemas and data types
- [ ] Flatten GeoJSON, explode arrays into child tables
- [ ] Normalize join keys (trim, case, diacritics, leading zeros)
- [ ] Duplicate check; document removed/flagged counts
- [ ] Write each cleaned dataset as an Iceberg table

## Step 5: Integrate
- [ ] Join all three on normalized keys
- [ ] Document unmatched rows per side and why
- [ ] Curated Iceberg tables (e.g. `listing_crime_enriched`, `host_neighbourhood_summary`)
- [ ] Document what one row of each table means

## Step 6: Validation
- [ ] Row counts raw -> clean -> curated, differences explained
- [ ] Join keys non-null and unique where expected
- [ ] Hand trace of 3 records from source to curated
- [ ] Whole pipeline runs from `docker compose up`

## Step 7: Serve via Athena
- [ ] Register curated tables in Glue Data Catalog
- [ ] 3+ Athena views/saved queries answering the business questions
- [ ] Results in the final report
- [ ] Business questions answered

## Deliverables
- [ ] Zip of repo to Gradescope (no large datasets in git; make them available to staff)
- [ ] Slide deck PDF (use instructor template)

## Proposed repo layout
```
.
├── README.md
├── docker-compose.yml
├── .env.example
├── data/                  # gitignored, large raw files
├── sources/               # bootstrap/load scripts for source systems
├── extract/               # source -> S3 bronze + manifests
├── spark/
│   ├── clean/             # bronze -> silver Iceberg
│   └── curate/            # silver -> gold Iceberg
├── athena/                # views / saved queries (SQL)
├── validation/            # count and key checks
├── docs/                  # manifests, traces, report notes
└── report/                # slide deck
```
