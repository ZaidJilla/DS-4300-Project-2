"""
Step 5: Silver -> Gold (data integration).

Joins the three datasets and writes the curated Iceberg tables that answer the
business questions.

    spark-submit spark/jobs/silver_to_gold.py

Joins
    listings   -> neighbourhoods   on the normalized neighbourhood name
    complaints -> neighbourhoods   point-in-polygon: the complaint's lat/long
                                   against the neighbourhood boundary

Gold tables
    gold.complaints_located        one row per complaint, with the neighbourhood
                                   it falls in (null when it falls in none)
    gold.neighbourhood_stats       one row per neighbourhood: supply, price and
                                   crime figures side by side (question 1)
    gold.host_type_by_neighbourhood
                                   one row per neighbourhood and host type, with
                                   that group's listing count and price, next to
                                   the neighbourhood's crime density (question 2)

Rerun-safe: each table is fully replaced.
"""

import json
import os
from datetime import datetime, timezone

import boto3
import pandas as pd
from botocore.config import Config
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.window import Window

BUCKET = os.environ.get("LAKE_BUCKET", "ds4300-p2")
S3_ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://floci:4566")

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "000000000000"),
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    config=Config(s3={"addressing_style": "path"}),
)

REPORT = {"generated_utc": datetime.now(timezone.utc).isoformat(), "joins": {}}


# --------------------------------------------------------- point in polygon
# Built once per Python worker and reused for every batch of complaints.
_TREE = {}


def locate_points(lons, lats, polygons_wkt, keys):
    """Return, for each point, the key of the polygon containing it.

    Points that fall in no polygon get None. When a point sits in more than one
    polygon (or exactly on a shared edge) the alphabetically first key wins, so
    the answer is the same on every run. Pure function of its inputs so it can
    be tested without Spark.
    """
    import numpy as np
    import shapely
    from shapely import STRtree

    cache_key = id(polygons_wkt)
    if cache_key not in _TREE:
        geoms = shapely.from_wkt(list(polygons_wkt))
        _TREE.clear()
        _TREE[cache_key] = STRtree(geoms)
    tree = _TREE[cache_key]

    points = shapely.points(np.asarray(lons, dtype=float), np.asarray(lats, dtype=float))
    # "intersects" rather than "within" so a point exactly on a boundary still
    # lands in a neighbourhood instead of falling between two of them.
    pairs = tree.query(points, predicate="intersects")  # shape (2, n_hits)

    order = np.array(keys, dtype=object)
    out = [None] * len(points)
    for point_i, poly_i in zip(pairs[0], pairs[1]):
        k = order[poly_i]
        if out[point_i] is None or k < out[point_i]:
            out[point_i] = k
    return out


def make_locator(polygons_wkt, keys):
    """Wrap locate_points as a Spark pandas UDF with the polygons baked in."""
    wkts, ks = tuple(polygons_wkt), tuple(keys)

    @pandas_udf("string")
    def locate(lon: pd.Series, lat: pd.Series) -> pd.Series:
        return pd.Series(locate_points(lon.values, lat.values, wkts, ks))

    return locate


# ------------------------------------------------------------------ helpers
def write(df, table, comment):
    df.writeTo(table).using("iceberg").tableProperty("comment", comment).createOrReplace()
    n = df.sparkSession.table(table).count()
    print(f"  wrote {table}: {n} rows")
    return n


def main():
    spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    listings = spark.table("silver.listings")
    complaints = spark.table("silver.complaints")
    hoods = spark.table("silver.neighbourhoods")

    # ----------------------------------------------- complaints -> neighbourhood
    print("locating complaints (point in polygon)")
    boundary_rows = hoods.select("neighbourhood_key", "geometry_wkt").orderBy(
        "neighbourhood_key").collect()
    locate = make_locator([r["geometry_wkt"] for r in boundary_rows],
                          [r["neighbourhood_key"] for r in boundary_rows])

    located = (
        complaints
        .withColumn("neighbourhood_key", locate(F.col("longitude"), F.col("latitude")))
        .withColumn("matched_neighbourhood", F.col("neighbourhood_key").isNotNull())
        .select("complaint_id", "complaint_date", "offense_level", "is_felony",
                "offense_desc", "precinct", "latitude", "longitude",
                "neighbourhood_key", "matched_neighbourhood")
    )
    located.cache()
    n_located = write(
        located, "gold.complaints_located",
        "One row per 2026 NYPD complaint with the neighbourhood it falls inside")

    complaints_total = located.count()
    complaints_unmatched = located.filter(~F.col("matched_neighbourhood")).count()

    # ------------------------------------------------- per-neighbourhood figures
    crime = (
        located.filter(F.col("matched_neighbourhood"))
        .groupBy("neighbourhood_key")
        .agg(F.count("*").alias("complaint_count"),
             F.sum(F.col("is_felony").cast("int")).alias("felony_count"))
    )

    supply = (
        listings.groupBy("neighbourhood_key")
        .agg(
            F.count("*").alias("listing_count"),
            F.sum(F.col("has_price").cast("int")).alias("priced_listing_count"),
            F.round(F.avg(F.col("price").cast("double")), 2).alias("avg_price"),
            F.round(F.expr("percentile(cast(price as double), 0.5)"), 2).alias("median_price"),
            F.countDistinct("host_id").alias("host_count"),
            F.sum((F.col("host_type") == "commercial").cast("int")).alias("commercial_listing_count"),
            F.sum((F.col("host_type") == "individual").cast("int")).alias("individual_listing_count"),
        )
    )

    stats = (
        hoods.select("neighbourhood_key", "neighbourhood", "borough", "area_sqkm")
        .join(supply, "neighbourhood_key", "left")
        .join(crime, "neighbourhood_key", "left")
        .fillna(0, subset=["listing_count", "priced_listing_count", "host_count",
                           "commercial_listing_count", "individual_listing_count",
                           "complaint_count", "felony_count"])
        .withColumn("complaints_per_sqkm",
                    F.round(F.col("complaint_count") / F.col("area_sqkm"), 2))
        .withColumn("felonies_per_sqkm",
                    F.round(F.col("felony_count") / F.col("area_sqkm"), 2))
        .withColumn("listings_per_sqkm",
                    F.round(F.col("listing_count") / F.col("area_sqkm"), 2))
        .withColumn("commercial_share",
                    F.when(F.col("listing_count") > 0,
                           F.round(F.col("commercial_listing_count") / F.col("listing_count"), 4)))
        # Quartile 4 is the highest crime density. Neighbourhoods are ranked
        # against each other, so the tier is relative to this city, not an
        # absolute threshold.
        .withColumn("crime_density_quartile",
                    F.ntile(4).over(Window.orderBy("complaints_per_sqkm")))
    )
    stats.cache()
    n_stats = write(
        stats, "gold.neighbourhood_stats",
        "One row per neighbourhood: listing supply, price and crime density")

    # ---------------------------------------- host type x neighbourhood (Q2)
    by_type = (
        listings.groupBy("neighbourhood_key", "host_type")
        .agg(
            F.count("*").alias("listing_count"),
            F.countDistinct("host_id").alias("host_count"),
            F.sum(F.col("has_price").cast("int")).alias("priced_listing_count"),
            F.round(F.avg(F.col("price").cast("double")), 2).alias("avg_price"),
            F.round(F.expr("percentile(cast(price as double), 0.5)"), 2).alias("median_price"),
        )
        .join(
            stats.select("neighbourhood_key", "neighbourhood", "borough",
                         "complaints_per_sqkm", "crime_density_quartile"),
            "neighbourhood_key", "inner")
    )
    n_by_type = write(
        by_type, "gold.host_type_by_neighbourhood",
        "One row per neighbourhood and host type with that group's price, "
        "next to the neighbourhood's crime density")

    # --------------------------------------------------- unmatched row report
    hood_keys = hoods.select("neighbourhood_key").distinct()
    listings_no_hood = listings.join(hood_keys, "neighbourhood_key", "left_anti")
    hoods_no_listings = hoods.join(
        listings.select("neighbourhood_key").distinct(), "neighbourhood_key", "left_anti")
    hoods_no_crime = stats.filter(F.col("complaint_count") == 0)

    REPORT["joins"] = {
        "listings_to_neighbourhoods": {
            "method": "equality on normalized neighbourhood name",
            "listing_rows": listings.count(),
            "listings_without_neighbourhood": listings_no_hood.count(),
            "neighbourhoods": hoods.count(),
            "neighbourhoods_without_listings": hoods_no_listings.count(),
            "hypothesis": (
                "Both sides come from the same Inside Airbnb snapshot, so every "
                "listing name is expected to match. Neighbourhoods with no "
                "listings are places Airbnb publishes a boundary for but where "
                "nobody lists (parks, industrial land, very small areas)."),
        },
        "complaints_to_neighbourhoods": {
            "method": "point in polygon, complaint lat/long inside the boundary",
            "complaint_rows": complaints_total,
            "complaints_matched": complaints_total - complaints_unmatched,
            "complaints_without_neighbourhood": complaints_unmatched,
            "neighbourhoods_without_complaints": hoods_no_crime.count(),
            "hypothesis": (
                "Unmatched complaints fall outside every Airbnb boundary. Inside "
                "Airbnb draws neighbourhoods from the residential street grid, so "
                "water, large parks, airports and cemeteries often sit in gaps "
                "between polygons. NYPD also snaps some coordinates to the "
                "centre of a block, which can land just outside a boundary."),
        },
        "gold_tables": {
            "gold.complaints_located": n_located,
            "gold.neighbourhood_stats": n_stats,
            "gold.host_type_by_neighbourhood": n_by_type,
        },
    }

    s3.put_object(Bucket=BUCKET, Key="reports/integration_report.json",
                  Body=json.dumps(REPORT, indent=2).encode())
    print(f"\nintegration report -> s3://{BUCKET}/reports/integration_report.json")
    print(json.dumps(REPORT, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()
