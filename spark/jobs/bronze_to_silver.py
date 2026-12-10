"""
Step 4: Bronze -> Silver.

Reads the raw files written by extract_to_bronze.py, applies explicit types,
flattens the nested boundary documents, normalizes the join keys, removes
duplicates and unusable records, and writes each cleaned dataset as an Iceberg
table in the `silver` Glue database.

    spark-submit spark/jobs/bronze_to_silver.py

silver.listings              one row per Airbnb listing
silver.complaints            one row per NYPD complaint, 2026, usable coordinates
silver.neighbourhoods        one row per neighbourhood, with geometry and area
silver.neighbourhood_rings   child table, one row per polygon ring

Rerun-safe: each table is fully replaced, so running this twice produces the
same tables rather than doubling them.
"""

import json
import os
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, StringType, StructField,
                               StructType)

BUCKET = os.environ.get("LAKE_BUCKET", "ds4300-p2")
S3_ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://floci:4566")

# A listing belongs to a commercial host at this many listings or more. Hosts
# with 2 to 4 sit in neither group: one spare apartment is not clearly a
# business, and including them would blur the comparison. They stay in the
# table labelled "ambiguous" so the size of that middle group is visible.
COMMERCIAL_MIN_LISTINGS = 5

# NYC's bounding box. A handful of complaint rows carry (0, 0) or a longitude
# copied from the latitude column; they cannot be placed on a map.
NYC_LAT = (40.40, 41.00)
NYC_LON = (-74.30, -73.60)

# The complaint file is "year to date" for 2026 but also carries complaints
# reported this year about incidents going back to 2015. The analysis compares
# one year of crime against one snapshot of listings, so it keeps 2026 only.
WINDOW_YEAR = 2026

# Projected CRS used for area. EPSG:4326 coordinates are angles, so an area
# computed directly on them is in square degrees and means nothing. UTM zone
# 18N covers New York City and is in metres.
AREA_CRS = "EPSG:32618"

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "000000000000"),
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    config=Config(s3={"addressing_style": "path"}),
)

# Collected as the job runs and written to S3 at the end, so Step 6 can report
# what cleaning removed without re-deriving it.
REPORT = {"generated_utc": datetime.now(timezone.utc).isoformat(), "datasets": {}}


def latest_load_date(dataset):
    """Find the most recent raw/<dataset>/<date>/ prefix in Bronze."""
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    prefixes = [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
    if not prefixes:
        raise SystemExit(f"no Bronze data for '{dataset}'. Run the extract first.")
    return sorted(prefixes)[-1].rstrip("/").split("/")[-1]


def raw_path(dataset, filename):
    return f"s3a://{BUCKET}/raw/{dataset}/{latest_load_date(dataset)}/{filename}"


def norm_key(column):
    """Normalize a neighbourhood name into a join key.

    Trims the ends, collapses runs of internal whitespace to one space, folds
    case. The two sides already agree in this snapshot, but a later Inside
    Airbnb export can differ in spacing or case, and the key has to survive
    that without anyone noticing it broke.
    """
    return F.lower(F.trim(F.regexp_replace(column, r"\s+", " ")))


def write(df, table, comment=None):
    """Replace a Silver table outright and report the row count."""
    writer = df.writeTo(table).using("iceberg")
    if comment:
        writer = writer.tableProperty("comment", comment)
    writer.createOrReplace()
    n = df.sparkSession.table(table).count()
    print(f"  wrote {table}: {n} rows")
    return n


# ---------------------------------------------------------------- listings
LISTING_COLUMNS = [
    ("id", "bigint"),
    ("name", "string"),
    ("host_id", "bigint"),
    ("host_profile_id", "bigint"),
    ("host_name", "string"),
    ("neighbourhood_group", "string"),
    ("neighbourhood", "string"),
    ("latitude", "double"),
    ("longitude", "double"),
    ("room_type", "string"),
    ("price", "decimal(10,2)"),
    ("minimum_nights", "int"),
    ("number_of_reviews", "int"),
    ("last_review", "date"),
    ("reviews_per_month", "double"),
    ("calculated_host_listings_count", "int"),
    ("availability_365", "int"),
    ("number_of_reviews_ltm", "int"),
    ("license", "string"),
]


def clean_listings(spark):
    print("silver.listings")
    raw = spark.read.parquet(raw_path("listings", "listings.parquet"))
    before = raw.count()

    typed = raw.select(*[F.col(c).cast(t).alias(c) for c, t in LISTING_COLUMNS])

    # One row per listing id. This snapshot has no duplicates, but a listing
    # scraped twice would otherwise be counted twice in every per-neighbourhood
    # figure, so the guard stays.
    deduped = typed.dropDuplicates(["id"])
    dupes_removed = before - deduped.count()

    out = (
        deduped
        .withColumn("neighbourhood_key", norm_key(F.col("neighbourhood")))
        .withColumn(
            "host_type",
            F.when(F.col("calculated_host_listings_count") >= COMMERCIAL_MIN_LISTINGS,
                   F.lit("commercial"))
             .when(F.col("calculated_host_listings_count") == 1, F.lit("individual"))
             .otherwise(F.lit("ambiguous")),
        )
        # Inside Airbnb leaves price empty when a listing's calendar showed no
        # bookable night at scrape time. Those rows are kept, because they are
        # still real supply for the density questions, but they are flagged so
        # every price figure can exclude them explicitly.
        .withColumn("has_price", F.col("price").isNotNull())
        .withColumn("load_date", F.lit(latest_load_date("listings")))
    )

    n = write(out, "silver.listings",
              "Airbnb listings, typed and keyed on normalized neighbourhood name")

    REPORT["datasets"]["listings"] = {
        "bronze_rows": before,
        "silver_rows": n,
        "duplicate_ids_removed": dupes_removed,
        "rows_without_price": out.filter(~F.col("has_price")).count(),
        "host_type_counts": {r["host_type"]: r["count"]
                             for r in out.groupBy("host_type").count().collect()},
    }
    return out


# -------------------------------------------------------------- complaints
COMPLAINT_COLUMNS = [
    ("CMPLNT_NUM", "string", "complaint_id"),
    ("CMPLNT_FR_DT", "string", "complaint_date_raw"),
    ("BORO_NM", "string", "borough"),
    ("ADDR_PCT_CD", "int", "precinct"),
    ("LAW_CAT_CD", "string", "offense_level"),
    ("OFNS_DESC", "string", "offense_desc"),
    ("PD_DESC", "string", "offense_detail"),
    ("CRM_ATPT_CPTD_CD", "string", "completed_or_attempted"),
    ("PREM_TYP_DESC", "string", "premises_type"),
    ("LOC_OF_OCCUR_DESC", "string", "location_of_occurrence"),
    ("Latitude", "double", "latitude"),
    ("Longitude", "double", "longitude"),
]


def clean_complaints(spark):
    print("silver.complaints")
    raw = spark.read.parquet(raw_path("complaints", "complaints.parquet"))
    before = raw.count()

    typed = raw.select(*[F.col(src).cast(t).alias(dst)
                         for src, t, dst in COMPLAINT_COLUMNS])

    deduped = typed.dropDuplicates(["complaint_id"])
    dupes_removed = before - deduped.count()

    # The file stores dates as MM/DD/YYYY text.
    dated = deduped.withColumn(
        "complaint_date", F.to_date(F.col("complaint_date_raw"), "MM/dd/yyyy")
    ).drop("complaint_date_raw")

    unparseable = dated.filter(F.col("complaint_date").isNull()).count()

    in_window = dated.filter(F.year("complaint_date") == WINDOW_YEAR)
    outside_window = dated.count() - in_window.count()

    usable = F.col("latitude").between(*NYC_LAT) & F.col("longitude").between(*NYC_LON)
    bad_coords = in_window.filter(~usable | F.col("latitude").isNull()).count()

    out = (
        in_window.filter(usable)
        .withColumn("is_felony", F.col("offense_level") == F.lit("FELONY"))
        .withColumn("load_date", F.lit(latest_load_date("complaints")))
    )

    n = write(out, "silver.complaints",
              f"NYPD complaints for {WINDOW_YEAR} with usable coordinates")

    REPORT["datasets"]["complaints"] = {
        "bronze_rows": before,
        "silver_rows": n,
        "duplicate_ids_removed": dupes_removed,
        "unparseable_dates_removed": unparseable,
        f"outside_{WINDOW_YEAR}_removed": outside_window,
        "unusable_coordinates_removed": bad_coords,
        "offense_level_counts": {r["offense_level"]: r["count"]
                                 for r in out.groupBy("offense_level").count().collect()},
    }
    return out


# ---------------------------------------------------------- neighbourhoods
# The boundary documents are GeoJSON features. Declaring the schema rather than
# letting Spark infer it keeps the coordinate nesting explicit: a MultiPolygon
# is a list of polygons, each a list of rings, each a list of [lon, lat] pairs.
GEOJSON_SCHEMA = StructType([
    StructField("type", StringType()),
    StructField("properties", StructType([
        StructField("neighbourhood", StringType()),
        StructField("neighbourhood_group", StringType()),
    ])),
    StructField("geometry", StructType([
        StructField("type", StringType()),
        StructField("coordinates",
                    ArrayType(ArrayType(ArrayType(ArrayType(DoubleType()))))),
    ])),
])


def clean_neighbourhoods(spark):
    print("silver.neighbourhoods")
    raw = spark.read.schema(GEOJSON_SCHEMA).json(
        raw_path("neighbourhoods", "neighbourhoods.jsonl"))
    before = raw.count()

    # Flatten the nested document into columns.
    flat = raw.select(
        F.col("properties.neighbourhood").alias("neighbourhood"),
        F.col("properties.neighbourhood_group").alias("borough"),
        F.col("geometry.coordinates").alias("coordinates"),
    )

    # A feature with no name or no geometry cannot be joined to or measured.
    unusable = flat.filter(
        F.col("neighbourhood").isNull() | F.col("coordinates").isNull()).count()
    flat = flat.filter(
        F.col("neighbourhood").isNotNull() & F.col("coordinates").isNotNull())

    # Three neighbourhoods arrive as two features each (Bayswater, City Island
    # and Howard Beach), because each is split across separate land masses.
    # Dropping one of the pair would throw away part of the neighbourhood, and
    # in two of the three the part kept would be the smaller sliver, so the
    # features are dissolved into one multi-part geometry per name instead.
    rows = flat.collect()
    grouped = {}
    for r in rows:
        grouped.setdefault((r["neighbourhood"], r["borough"]), []).append(
            r["coordinates"])
    dissolved = sum(len(v) for v in grouped.values()) - len(grouped)

    # Geometry is handled on the driver: there are only 233 features, so there
    # is nothing to gain from distributing the work.
    measured, rings = [], []
    for (name, borough), parts in grouped.items():
        wkt, area_sqkm, ring_specs, repaired = _measure(parts)
        measured.append((name, borough, wkt, area_sqkm, len(parts), repaired))
        for polygon_index, ring_index, is_hole, n_vertices, ring_wkt in ring_specs:
            rings.append((name, polygon_index, ring_index, is_hole,
                          n_vertices, ring_wkt))
    hoods = spark.createDataFrame(
        measured,
        "neighbourhood string, borough string, geometry_wkt string, "
        "area_sqkm double, source_feature_count int, geometry_repaired boolean",
    ).withColumn("neighbourhood_key", norm_key(F.col("neighbourhood")))

    n = write(hoods, "silver.neighbourhoods",
              "Neighbourhood boundaries with WKT geometry and projected area")

    # Child table from exploding the coordinate arrays: one row per ring, which
    # is how a MultiPolygon's parts are counted.
    rings_df = spark.createDataFrame(
        rings,
        "neighbourhood string, polygon_index int, ring_index int, "
        "is_hole boolean, vertex_count int, ring_wkt string",    
    ).withColumn("neighbourhood_key", norm_key(F.col("neighbourhood")))

    rings_n = write(rings_df, "silver.neighbourhood_rings",
                    "One row per polygon ring of a neighbourhood boundary")

    REPORT["datasets"]["neighbourhoods"] = {
        "bronze_features": before,
        "silver_rows": n,
        "features_dissolved_into_existing_names": dissolved,
        "unusable_features_removed": unusable,
        "geometries_repaired": hoods.filter(F.col("geometry_repaired")).count(),
        "ring_rows": rings_n,
    }
    return hoods


def _measure(parts):
    """Build the WKT, projected area, and ring inventory for one neighbourhood.

    `parts` is the coordinate array of every GeoJSON feature carrying this
    neighbourhood's name, so a name split across two features is measured as
    one geometry.
    """
    from pyproj import Transformer
    from shapely.geometry import LineString, MultiPolygon, Polygon
    from shapely.ops import transform, unary_union
    from shapely.validation import make_valid

    polys, ring_specs, p_i = [], [], 0
    for coordinates in parts:
        for polygon in coordinates:
            shell = [(x, y) for x, y in polygon[0]]
            holes = [[(x, y) for x, y in ring] for ring in polygon[1:]]
            polys.append(Polygon(shell, holes))
            # Each ring is stored as a closed LINESTRING rather than a
            # LINEARRING. The two describe the same vertices, but LINESTRING is
            # the form every WKT reader accepts, including Athena's.
            ring_specs.append((p_i, 0, False, len(shell), LineString(shell).wkt))
            for h_i, hole in enumerate(holes, start=1):
                ring_specs.append((p_i, h_i, True, len(hole), LineString(hole).wkt))
            p_i += 1

    geom = MultiPolygon(polys)

    # Seven of the boundaries are self-intersecting. An invalid polygon gives
    # unreliable answers to "does this point fall inside", so they are repaired
    # before anything is measured or joined against them.
    repaired = not geom.is_valid
    if repaired:
        geom = make_valid(geom)
    if len(parts) > 1:
        geom = unary_union([geom])

    # Reproject out of degrees into metres before measuring.
    to_metres = Transformer.from_crs("EPSG:4326", AREA_CRS, always_xy=True)
    projected = transform(to_metres.transform, geom)

    return geom.wkt, projected.area / 1_000_000.0, ring_specs, repaired


def main():
    spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    clean_listings(spark)
    clean_complaints(spark)
    clean_neighbourhoods(spark)

    s3.put_object(Bucket=BUCKET, Key="reports/cleaning_report.json",
                  Body=json.dumps(REPORT, indent=2).encode())
    print(f"\ncleaning report -> s3://{BUCKET}/reports/cleaning_report.json")
    print(json.dumps(REPORT, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()