#!/bin/sh
# Creates the buckets and Glue databases the pipeline writes into. Runs inside
# the pipeline container, because the Floci image ships no AWS CLI of its own.
#
# Idempotent: every check is "does this exist already", so it is safe to rerun
# on every container start.
set -eu

ENDPOINT="${AWS_ENDPOINT_URL:-http://floci:4566}"
LAKE_BUCKET="${LAKE_BUCKET:-ds4300-p2}"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_database() {
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"LocationUri\":\"$2\"}"
  fi
}

# Bronze: the raw extracted files, already written by extract_to_bronze.py.
ensure_bucket "$LAKE_BUCKET"

# Silver and Gold: Iceberg tables. One Glue database per Medallion layer, each
# with its own prefix under the warehouse bucket.
ensure_bucket warehouse
ensure_bucket athena-results

ensure_database silver "s3://warehouse/silver"
ensure_database gold   "s3://warehouse/gold"

echo "[bootstrap] done"