"""
Step 6: Validation.

1. Row counts raw -> clean -> curated, with every difference explained by a
   number the cleaning or integration job recorded.
2. Join keys in the curated tables are not null, and unique where expected.
3. Referential checks: every key in a curated table exists in its parent.

    spark-submit validation/validate.py

Writes reports/validation_report.json to S3 and docs/validation_report.json to
the repo, and exits non-zero if any check fails.
"""

import json
import os
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("LAKE_BUCKET", "ds4300-p2")
S3_ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://floci:4566")

s3 = boto3.client(
    "s3", endpoint_url=S3_ENDPOINT,
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "000000000000"),
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    config=Config(s3={"addressing_style": "path"}),
)

CHECKS = []


def record(name, ok, detail):
    CHECKS.append({"check": name, "status": "PASS" if ok else "FAIL", "detail": detail})
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")


def read_json(key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())


def latest_manifest(dataset):
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    date = sorted(p["Prefix"] for p in resp["CommonPrefixes"])[-1].rstrip("/").split("/")[-1]
    return read_json(f"raw/{dataset}/{date}/_manifest.json")


def not_null_unique(spark, table, cols, name=None):
    """Assert the key columns are never null and identify exactly one row."""
    df = spark.table(table)
    total = df.count()
    nulls = df.filter(F.expr(" OR ".join(f"{c} IS NULL" for c in cols))).count()
    distinct = df.select(*cols).distinct().count()
    label = name or f"{table} ({', '.join(cols)})"
    record(f"{label}: not null", nulls == 0, f"{nulls} null of {total} rows")
    record(f"{label}: unique", distinct == total, f"{distinct} distinct of {total} rows")


def main():
    spark = SparkSession.builder.appName("validate").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    baseline = json.load(open("sources/baseline_counts.json"))["counts"]
    cleaning = read_json("reports/cleaning_report.json")["datasets"]
    integ = read_json("reports/integration_report.json")["joins"]
    count = lambda t: spark.table(t).count()  # noqa: E731

    # ------------------------------------------------ 1. row counts by layer
    print("\n1. Row counts: source -> bronze -> silver -> gold")
    L, C, N = cleaning["listings"], cleaning["complaints"], cleaning["neighbourhoods"]
    layers = {
        "listings": {
            "source": baseline["listings"],
            "bronze": latest_manifest("listings")["row_count"],
            "silver": count("silver.listings"),
            "gold": spark.table("gold.neighbourhood_stats")
                         .agg(F.sum("listing_count")).first()[0],
            "gold_table": "gold.neighbourhood_stats (sum of listing_count)",
            "explained": f"{L['duplicate_ids_removed']} duplicate ids removed in silver",
        },
        "complaints": {
            "source": baseline["complaints"],
            "bronze": latest_manifest("complaints")["row_count"],
            "silver": count("silver.complaints"),
            "gold": count("gold.complaints_located"),
            "gold_table": "gold.complaints_located",
            "explained": (f"silver drops {C['duplicate_ids_removed']} duplicates, "
                          f"{C['outside_2026_removed']} outside 2026, "
                          f"{C['unusable_coordinates_removed']} with unusable coordinates; "
                          "gold keeps every silver row"),
        },
        "neighbourhoods": {
            "source": baseline["neighbourhoods"],
            "bronze": latest_manifest("neighbourhoods")["row_count"],
            "silver": count("silver.neighbourhoods"),
            "gold": count("gold.neighbourhood_stats"),
            "gold_table": "gold.neighbourhood_stats",
            "explained": (f"{N['features_dissolved_into_existing_names']} features share a "
                          "name with another feature and are merged into one row"),
        },
    }
    for ds, r in layers.items():
        print(f"  {ds:<15} source {r['source']:>7}  bronze {r['bronze']:>7}  "
              f"silver {r['silver']:>7}  gold {r['gold']:>7}   {r['explained']}")

    record("source = bronze (all datasets)",
           all(r["source"] == r["bronze"] for r in layers.values()),
           ", ".join(f"{d}={r['source']}/{r['bronze']}" for d, r in layers.items()))

    # Every silver difference must be fully accounted for by the cleaning report.
    record("listings: silver = bronze - duplicates",
           layers["listings"]["silver"] == L["bronze_rows"] - L["duplicate_ids_removed"],
           f"{L['bronze_rows']} - {L['duplicate_ids_removed']} = {layers['listings']['silver']}")
    expect_c = (C["bronze_rows"] - C["duplicate_ids_removed"]
                - C["outside_2026_removed"] - C["unusable_coordinates_removed"])
    record("complaints: silver = bronze - duplicates - outside 2026 - bad coordinates",
           layers["complaints"]["silver"] == expect_c,
           f"{C['bronze_rows']} - {C['duplicate_ids_removed']} - {C['outside_2026_removed']}"
           f" - {C['unusable_coordinates_removed']} = {expect_c}")
    expect_n = N["bronze_features"] - N["unusable_features_removed"] - N["features_dissolved_into_existing_names"]
    record("neighbourhoods: silver = features - unusable - merged",
           layers["neighbourhoods"]["silver"] == expect_n,
           f"{N['bronze_features']} - {N['unusable_features_removed']} - "
           f"{N['features_dissolved_into_existing_names']} = {expect_n}")

    # Gold must neither lose nor invent rows relative to silver.
    record("gold keeps every listing",
           layers["listings"]["gold"] == layers["listings"]["silver"],
           f"neighbourhood_stats sums to {layers['listings']['gold']}, silver has "
           f"{layers['listings']['silver']}")
    by_type_total = spark.table("gold.host_type_by_neighbourhood").agg(
        F.sum("listing_count")).first()[0]
    record("gold.host_type_by_neighbourhood keeps every listing",
           by_type_total == layers["listings"]["silver"],
           f"{by_type_total} listings across host-type groups")
    record("gold keeps every complaint",
           layers["complaints"]["gold"] == layers["complaints"]["silver"],
           f"{layers['complaints']['gold']} of {layers['complaints']['silver']}")
    matched_in_stats = spark.table("gold.neighbourhood_stats").agg(
        F.sum("complaint_count")).first()[0]
    matched_in_located = spark.table("gold.complaints_located").filter(
        F.col("matched_neighbourhood")).count()
    record("complaints counted in neighbourhood_stats = complaints matched to a polygon",
           matched_in_stats == matched_in_located == integ["complaints_to_neighbourhoods"]["complaints_matched"],
           f"{matched_in_stats} = {matched_in_located} = "
           f"{integ['complaints_to_neighbourhoods']['complaints_matched']}")

    # ------------------------------------------------------- 2. key checks
    print("\n2. Join keys: not null and unique")
    not_null_unique(spark, "silver.listings", ["id"])
    not_null_unique(spark, "silver.complaints", ["complaint_id"])
    not_null_unique(spark, "silver.neighbourhoods", ["neighbourhood_key"])
    not_null_unique(spark, "silver.neighbourhood_rings",
                    ["neighbourhood_key", "polygon_index", "ring_index"])
    not_null_unique(spark, "gold.neighbourhood_stats", ["neighbourhood_key"])
    not_null_unique(spark, "gold.host_type_by_neighbourhood",
                    ["neighbourhood_key", "host_type"])
    not_null_unique(spark, "gold.complaints_located", ["complaint_id"])

    nulls = spark.table("silver.listings").filter(F.col("neighbourhood_key").isNull()).count()
    record("silver.listings.neighbourhood_key: not null (listing join key)",
           nulls == 0, f"{nulls} null")

    # complaints_located.neighbourhood_key is allowed to be null, but only for
    # complaints that fell outside every polygon, and exactly that many.
    located = spark.table("gold.complaints_located")
    null_keys = located.filter(F.col("neighbourhood_key").isNull()).count()
    expected_unmatched = integ["complaints_to_neighbourhoods"]["complaints_without_neighbourhood"]
    record("complaints_located.neighbourhood_key null only where no polygon matched",
           null_keys == expected_unmatched == located.filter(~F.col("matched_neighbourhood")).count(),
           f"{null_keys} null keys = {expected_unmatched} unmatched complaints (expected, not a fault)")

    # ------------------------------------------------ 3. referential checks
    print("\n3. Referential integrity")
    stats = spark.table("gold.neighbourhood_stats").select("neighbourhood_key")
    orphans = located.filter(F.col("neighbourhood_key").isNotNull()).join(
        stats, "neighbourhood_key", "left_anti").count()
    record("every located complaint points at a real neighbourhood", orphans == 0,
           f"{orphans} orphans")
    orphans = spark.table("silver.listings").join(
        stats, "neighbourhood_key", "left_anti").count()
    record("every listing points at a real neighbourhood", orphans == 0,
           f"{orphans} orphans")
    orphans = spark.table("silver.neighbourhood_rings").join(
        stats, "neighbourhood_key", "left_anti").count()
    record("every ring belongs to a real neighbourhood", orphans == 0,
           f"{orphans} orphans")
    orphans = spark.table("gold.host_type_by_neighbourhood").join(
        stats, "neighbourhood_key", "left_anti").count()
    record("every host-type group belongs to a real neighbourhood", orphans == 0,
           f"{orphans} orphans")

    # ---------------------------------------------------------------- report
    failed = [c for c in CHECKS if c["status"] == "FAIL"]
    report = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "layer_counts": {d: {k: (int(v) if isinstance(v, (int, float)) else v)
                             for k, v in r.items()} for d, r in layers.items()},
        "checks": CHECKS,
        "passed": len(CHECKS) - len(failed),
        "failed": len(failed),
    }
    body = json.dumps(report, indent=2).encode()
    s3.put_object(Bucket=BUCKET, Key="reports/validation_report.json", Body=body)
    os.makedirs("docs", exist_ok=True)
    with open("docs/validation_report.json", "wb") as f:
        f.write(body)

    print(f"\n{report['passed']} passed, {report['failed']} failed")
    spark.stop()
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
