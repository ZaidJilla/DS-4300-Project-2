"""
Step 2: Load the three source datasets into their source systems.

listings       -> MySQL    (flat, fixed schema, one row per listing)
complaints     -> MySQL    (flat, fixed schema, one row per complaint)
neighbourhoods -> MongoDB  (nested GeoJSON documents)

Re-running replaces the table or collection contents rather than appending, so
a second run cannot duplicate rows.
"""

import glob
import json
import os
from datetime import datetime, timezone

import pandas as pd
from pymongo import MongoClient
from sqlalchemy import create_engine

DATA = "databases"
# Hosts and ports come from the environment so the same script runs from a
# laptop (published ports on localhost) and inside the compose network.
MYSQL = (f"mysql+pymysql://root:ds4300@{os.environ.get('MYSQL_HOST', 'localhost')}"
         f":{os.environ.get('MYSQL_PORT', '3307')}/nycdata")
MONGO = (f"mongodb://{os.environ.get('MONGO_HOST', 'localhost')}"
         f":{os.environ.get('MONGO_PORT', '27018')}/")


def main():
    engine = create_engine(MYSQL)

    print("loading listings into mysql...")
    listings = pd.read_csv(f"{DATA}/listings.csv", low_memory=False)
    listings.to_sql("listings", engine, if_exists="replace",
                    index=False, chunksize=5000)
    print(f"  listings: {len(listings)} rows")

    print("loading complaints into mysql...")
    matches = glob.glob(f"{DATA}/NYPD_Complaint*.csv")
    if not matches:
        raise SystemExit(f"no NYPD complaint CSV found in {DATA}/")
    complaints = pd.read_csv(matches[0], low_memory=False)
    complaints.to_sql("complaints", engine, if_exists="replace",
                      index=False, chunksize=5000)
    print(f"  complaints: {len(complaints)} rows")

    print("loading neighbourhoods into mongo...")
    client = MongoClient(MONGO)
    db = client["nycdata"]
    db.neighbourhoods.drop()
    with open(f"{DATA}/neighbourhoods.geojson") as f:
        geo = json.load(f)
    db.neighbourhoods.insert_many(geo["features"])
    n_hoods = db.neighbourhoods.count_documents({})
    print(f"  neighbourhoods: {n_hoods} documents")

    # The Step 2 baseline. Recorded here rather than hardcoded downstream so it
    # describes the data actually loaded: a newer Inside Airbnb or NYPD
    # snapshot has different counts, and the extract should still be able to
    # confirm nothing was lost between the source systems and the lake.
    baseline = {
        "recorded_utc": datetime.now(timezone.utc).isoformat(),
        "counts": {
            "listings": len(listings),
            "complaints": len(complaints),
            "neighbourhoods": n_hoods,
        },
        "source_systems": {
            "listings": "mysql:nycdata.listings",
            "complaints": "mysql:nycdata.complaints",
            "neighbourhoods": "mongodb:nycdata.neighbourhoods",
        },
    }
    os.makedirs("sources", exist_ok=True)
    with open("sources/baseline_counts.json", "w") as f:
        json.dump(baseline, f, indent=2)
    print("\nbaseline counts recorded in sources/baseline_counts.json")

    print("done")


if __name__ == "__main__":
    main()