"""
Step 3: Extract from the source systems and load into the Bronze layer.

Reads each dataset out of its source system with no transformation applied and
writes it to S3 under raw/<dataset>/<date_loaded>/, next to a manifest
recording the source system, extract time, file names, and row count.

Idempotency: every run writes to a fixed object key inside its load-date
prefix, so running this twice on the same day overwrites the same objects
rather than adding more. The row count can never double.
"""

import io
import json
import os
from datetime import datetime, timezone

import boto3
import pandas as pd
from botocore.config import Config
from pymongo import MongoClient
from sqlalchemy import create_engine, text

MYSQL = (f"mysql+pymysql://root:ds4300@{os.environ.get('MYSQL_HOST', 'localhost')}"
         f":{os.environ.get('MYSQL_PORT', '3307')}/nycdata")
MONGO = (f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}"
         f":{os.environ.get('MONGO_PORT', '27018')}/")
S3_ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
BUCKET = "ds4300-p2"

# The Step 2 baseline, written by sources/load_sources.py. Read rather than
# hardcoded so the check still works against a newer snapshot: what matters is
# that Bronze holds exactly what the source systems hold.
BASELINE_PATH = "sources/baseline_counts.json"

try:
    with open(BASELINE_PATH) as _f:
        BASELINE = json.load(_f)["counts"]
except FileNotFoundError:
    raise SystemExit(
        f"{BASELINE_PATH} not found. Run sources/load_sources.py first; it "
        "records the Step 2 baseline this extract checks against."
    )

RUN_DATE = datetime.now(timezone.utc).strftime("%Y-%m-%d")

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)


def put(key, body):
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)


def write_manifest(dataset, source_system, extracted_at, files, row_count):
    manifest = {
        "dataset": dataset,
        "source_system": source_system,
        "extract_time_utc": extracted_at,
        "load_date": RUN_DATE,
        "files": files,
        "row_count": row_count,
        "baseline_count_step2": BASELINE[dataset],
        "counts_match": row_count == BASELINE[dataset],
    }
    put(f"raw/{dataset}/{RUN_DATE}/_manifest.json",
        json.dumps(manifest, indent=2).encode())
    return manifest


def extract_mysql_table(table, dataset):
    """Copy one MySQL table into Bronze as Parquet.

    Parquet rather than CSV because the rows leave a relational database with
    declared column types, and Parquet carries those types through to Spark
    where CSV would flatten everything back to strings. No values are altered,
    so this is still a 1:1 copy.
    """
    engine = create_engine(MYSQL)
    extracted_at = datetime.now(timezone.utc).isoformat()

    print(f"[{dataset}] reading from mysql...")
    df = pd.read_sql(text(f"SELECT * FROM {table}"), engine)

    # Columns MySQL returns as mixed-type objects cannot be written to Parquet
    # until they have one type. Casting to string preserves the characters
    # exactly; real typing happens in Step 4.
    for c in df.columns:
        if df[c].dtype == "object":
            df[c] = df[c].astype("string")

    buf = io.BytesIO()
    df.to_parquet(buf, index=False)

    key = f"raw/{dataset}/{RUN_DATE}/{dataset}.parquet"
    put(key, buf.getvalue())
    print(f"[{dataset}] wrote {len(df)} rows to s3://{BUCKET}/{key}")

    return write_manifest(dataset, f"mysql:nycdata.{table}",
                          extracted_at, [key], len(df))


def extract_mongo_collection(collection, dataset):
    """Copy one MongoDB collection into Bronze as JSON Lines.

    The boundary documents are nested, with arrays of coordinate arrays, so
    they stay in document form here. Flattening is Step 4's job.
    """
    client = MongoClient(MONGO)
    extracted_at = datetime.now(timezone.utc).isoformat()

    print(f"[{dataset}] reading from mongo...")
    docs = list(client["nycdata"][collection].find({}, {"_id": 0}))
    body = "\n".join(json.dumps(d) for d in docs).encode()

    key = f"raw/{dataset}/{RUN_DATE}/{dataset}.jsonl"
    put(key, body)
    print(f"[{dataset}] wrote {len(docs)} documents to s3://{BUCKET}/{key}")

    return write_manifest(dataset, f"mongodb:nycdata.{collection}",
                          extracted_at, [key], len(docs))


def main():
    manifests = [
        extract_mysql_table("listings", "listings"),
        extract_mysql_table("complaints", "complaints"),
        extract_mongo_collection("neighbourhoods", "neighbourhoods"),
    ]

    print("\n--- extract summary ---")
    bad = False
    for m in manifests:
        flag = "OK" if m["counts_match"] else "MISMATCH"
        print(f"{m['dataset']:<16}{m['row_count']:>8} rows   "
              f"(Step 2 baseline {m['baseline_count_step2']})   {flag}")
        bad = bad or not m["counts_match"]

    if bad:
        raise SystemExit("extract aborted: a dataset does not match its Step 2 baseline")

    print(f"\nbronze written to s3://{BUCKET}/raw/<dataset>/{RUN_DATE}/")


if __name__ == "__main__":
    main()