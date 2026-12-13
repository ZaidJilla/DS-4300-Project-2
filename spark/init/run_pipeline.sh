#!/bin/sh
# Runs the whole ELT pipeline in order. Started by `docker compose up`.
#
#   Step 2  load the source systems        sources/load_sources.py
#   Step 3  extract to bronze (S3 raw/)    extract/extract_to_bronze.py
#   Step 4  bronze -> silver (Iceberg)     spark/jobs/bronze_to_silver.py
#   Step 5  silver -> gold (Iceberg)       spark/jobs/silver_to_gold.py
#   Step 6  validation + hand trace        validation/*.py
#   Step 7  Athena saved queries           athena/create_views.py
#
# Every stage is rerun-safe, so running this twice gives the same result.
set -eu
cd /app

for f in databases/listings.csv databases/neighbourhoods.geojson; do
  [ -f "$f" ] || { echo "[pipeline] missing $f. See 'Getting the data' in README.md."; exit 1; }
done
ls databases/NYPD_Complaint*.csv >/dev/null 2>&1 || {
  echo "[pipeline] missing databases/NYPD_Complaint*.csv. See 'Getting the data' in README.md."; exit 1; }

step() { echo; echo "[pipeline] ===== $1 ====="; }

step "bootstrap lake (buckets, Glue databases)"
sh spark/init/bootstrap_lake.sh

step "Step 2: load source systems"
python sources/load_sources.py

step "Step 3: extract to bronze"
python extract/extract_to_bronze.py

step "Step 4: bronze -> silver"
spark-submit spark/jobs/bronze_to_silver.py

step "Step 5: silver -> gold"
spark-submit spark/jobs/silver_to_gold.py

step "Step 6: validation"
spark-submit validation/validate.py
spark-submit validation/trace_records.py

step "Step 7: Athena saved queries"
python athena/create_views.py

echo
echo "[pipeline] DONE. Gold tables are in Glue database 'gold'; query them with Athena at \$AWS_ENDPOINT_URL."
