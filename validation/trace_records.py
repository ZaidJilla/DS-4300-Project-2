"""
Step 6: trace three records from the source systems to the curated tables.

    spark-submit validation/trace_records.py

Picks three records deterministically and prints each one as it appears at
every stage (source system, bronze, silver, gold), writing docs/hand_trace.md.

    1. a commercial-host listing   MySQL -> bronze Parquet -> silver -> gold (2 tables)
    2. a felony complaint          MySQL -> bronze Parquet -> silver -> gold (2 tables)
    3. Howard Beach                MongoDB (2 features) -> bronze JSONL -> silver (merged) -> gold
"""

import json
import os

import boto3
import pymysql
from botocore.config import Config
from pymongo import MongoClient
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

OUT = []


def latest_date(dataset):
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    return sorted(p["Prefix"] for p in resp["CommonPrefixes"])[-1].rstrip("/").split("/")[-1]


def say(text=""):
    print(text)
    OUT.append(text)


def table(title, rows):
    """rows: list of dicts. Printed as a markdown table."""
    say(f"**{title}**")
    say()
    if not rows:
        say("_no row_")
        say()
        return
    cols = list(rows[0].keys())
    say("| " + " | ".join(cols) + " |")
    say("|" + "---|" * len(cols))
    for r in rows:
        say("| " + " | ".join(str(r[c]) for c in cols) + " |")
    say()


def pick(row, cols):
    d = row.asDict() if hasattr(row, "asDict") else row
    return {c: d.get(c) for c in cols}


def mysql_row(sql, args):
    conn = pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "localhost"),
        port=int(os.environ.get("MYSQL_PORT", "3307")),
        user="root", password="ds4300", database="nycdata",
        cursorclass=pymysql.cursors.DictCursor)
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def main():
    spark = SparkSession.builder.appName("trace").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    say("# Hand trace: three records from source to curated")
    say()

    # ------------------------------------------------- 1. a commercial listing
    say("## Record 1: a listing from a commercial host (MySQL -> gold)")
    say()
    silver_l = spark.table("silver.listings").filter(
        (F.col("host_type") == "commercial") & F.col("has_price")
    ).orderBy("id").first()
    lid = silver_l["id"]
    say(f"Chosen rule: the lowest listing id whose host has 5 or more listings and "
        f"which has a price. That is listing **{lid}**.")
    say()

    cols = ["id", "name", "host_id", "neighbourhood", "price",
            "calculated_host_listings_count"]
    table("Source: MySQL `nycdata.listings`",
          mysql_row("SELECT id, name, host_id, neighbourhood, price, "
                    "calculated_host_listings_count FROM listings WHERE id = %s", (lid,)))
    bronze = spark.read.parquet(
        f"s3a://{BUCKET}/raw/listings/{latest_date('listings')}/listings.parquet"
    ).filter(F.col("id") == lid).first()
    table("Bronze: `raw/listings/<date>/listings.parquet` (same values, no typing yet)",
          [pick(bronze, cols)])
    table("Silver: `silver.listings` (typed; key normalized; host type derived)",
          [pick(silver_l, cols + ["neighbourhood_key", "host_type", "has_price"])])
    key = silver_l["neighbourhood_key"]
    table("Gold: `gold.neighbourhood_stats` (this listing is one of `listing_count`)",
          [pick(r, ["neighbourhood", "listing_count", "commercial_listing_count",
                    "median_price", "complaint_count", "complaints_per_sqkm",
                    "crime_density_quartile"])
           for r in spark.table("gold.neighbourhood_stats")
           .filter(F.col("neighbourhood_key") == key).collect()])
    table("Gold: `gold.host_type_by_neighbourhood` (this listing is one of the commercial group)",
          [pick(r, ["neighbourhood", "host_type", "listing_count", "priced_listing_count",
                    "median_price"])
           for r in spark.table("gold.host_type_by_neighbourhood")
           .filter((F.col("neighbourhood_key") == key) & (F.col("host_type") == "commercial")).collect()])

    # ------------------------------------------------- 2. a felony complaint
    say("## Record 2: a felony complaint (MySQL -> gold)")
    say()
    located = spark.table("gold.complaints_located").filter(
        F.col("matched_neighbourhood") & F.col("is_felony")
    ).orderBy("complaint_id").first()
    cid = located["complaint_id"]
    say(f"Chosen rule: the lowest complaint id that is a felony and falls inside a "
        f"neighbourhood. That is complaint **{cid}**.")
    say()

    table("Source: MySQL `nycdata.complaints`",
          mysql_row("SELECT CMPLNT_NUM, CMPLNT_FR_DT, BORO_NM, ADDR_PCT_CD, LAW_CAT_CD, "
                    "Latitude, Longitude FROM complaints WHERE CMPLNT_NUM = %s", (cid,)))
    bronze = spark.read.parquet(
        f"s3a://{BUCKET}/raw/complaints/{latest_date('complaints')}/complaints.parquet"
    ).filter(F.col("CMPLNT_NUM") == cid).first()
    table("Bronze: `raw/complaints/<date>/complaints.parquet` (date is still text)",
          [pick(bronze, ["CMPLNT_NUM", "CMPLNT_FR_DT", "BORO_NM", "ADDR_PCT_CD",
                         "LAW_CAT_CD", "Latitude", "Longitude"])])
    silver_c = spark.table("silver.complaints").filter(F.col("complaint_id") == cid).first()
    table("Silver: `silver.complaints` (date parsed, coordinates validated, felony flag)",
          [pick(silver_c, ["complaint_id", "complaint_date", "borough", "precinct",
                           "offense_level", "latitude", "longitude", "is_felony"])])
    table("Gold: `gold.complaints_located` (point-in-polygon assigned a neighbourhood)",
          [pick(located, ["complaint_id", "latitude", "longitude", "neighbourhood_key",
                          "matched_neighbourhood"])])
    table("Gold: `gold.neighbourhood_stats` (this complaint is one of `complaint_count`, "
          "and one of `felony_count`)",
          [pick(r, ["neighbourhood", "complaint_count", "felony_count", "area_sqkm",
                    "complaints_per_sqkm"])
           for r in spark.table("gold.neighbourhood_stats")
           .filter(F.col("neighbourhood_key") == located["neighbourhood_key"]).collect()])

    # ---------------------------------------------- 3. a merged neighbourhood
    say("## Record 3: Howard Beach, a neighbourhood stored as two features (MongoDB -> gold)")
    say()
    say("Chosen because it exercises the merge: the source holds two documents for "
        "one neighbourhood name.")
    say()
    mongo = MongoClient(
        f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}:"
        f"{os.environ.get('MONGO_PORT', '27018')}/")["nycdata"]["neighbourhoods"]
    docs = list(mongo.find({"properties.neighbourhood": "Howard Beach"}, {"_id": 0}))
    table("Source: MongoDB `nycdata.neighbourhoods` (documents with this name)",
          [{"neighbourhood": d["properties"]["neighbourhood"],
            "borough": d["properties"]["neighbourhood_group"],
            "geometry_type": d["geometry"]["type"],
            "polygons": len(d["geometry"]["coordinates"])} for d in docs])
    bronze = spark.read.json(
        f"s3a://{BUCKET}/raw/neighbourhoods/{latest_date('neighbourhoods')}/neighbourhoods.jsonl"
    ).filter(F.col("properties.neighbourhood") == "Howard Beach").collect()
    table("Bronze: `raw/neighbourhoods/<date>/neighbourhoods.jsonl`",
          [{"neighbourhood": r["properties"]["neighbourhood"],
            "geometry_type": r["geometry"]["type"],
            "polygons": len(r["geometry"]["coordinates"])} for r in bronze])
    silver_n = spark.table("silver.neighbourhoods").filter(
        F.col("neighbourhood") == "Howard Beach").collect()
    table("Silver: `silver.neighbourhoods` (the features merged into one row, area in sq km)",
          [pick(r, ["neighbourhood", "borough", "neighbourhood_key", "area_sqkm",
                    "source_feature_count", "geometry_repaired"]) for r in silver_n])
    table("Silver: `silver.neighbourhood_rings` (child table: one row per ring)",
          [{"neighbourhood": "Howard Beach",
            "rings": spark.table("silver.neighbourhood_rings").filter(
                F.col("neighbourhood") == "Howard Beach").count()}])
    table("Gold: `gold.neighbourhood_stats` (the row listings and complaints join to)",
          [pick(r, ["neighbourhood", "area_sqkm", "listing_count", "median_price",
                    "complaint_count", "complaints_per_sqkm", "crime_density_quartile"])
           for r in spark.table("gold.neighbourhood_stats")
           .filter(F.col("neighbourhood") == "Howard Beach").collect()])

    os.makedirs("docs", exist_ok=True)
    with open("docs/hand_trace.md", "w") as f:
        f.write("\n".join(OUT) + "\n")
    print("\nwrote docs/hand_trace.md")
    spark.stop()


if __name__ == "__main__":
    main()
