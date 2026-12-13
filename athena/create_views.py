"""
Step 7: create the Athena views in the Glue `gold` database.

Runs every athena/*.sql file (one CREATE OR REPLACE VIEW each) through Athena,
also saves its SELECT as an Athena saved query, and prints the first rows of
the result. Safe to rerun.

    python athena/create_views.py              # inside the pipeline container

Uses AWS_ENDPOINT_URL when set (Floci); against real AWS leave it unset.
"""
import glob
import os
import time

import boto3

OUTPUT = "s3://athena-results/"
athena = boto3.client(
    "athena",
    endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
)


def run(sql):
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": "gold"},
        ResultConfiguration={"OutputLocation": OUTPUT},
    )["QueryExecutionId"]
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if st["State"] != "SUCCEEDED":
        raise SystemExit(f"query {st['State']}: {st.get('StateChangeReason')}\n{sql}")
    return qid


def show(qid):
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    for r in rows:
        print("   ", " | ".join(c.get("VarCharValue", "") for c in r["Data"]))


def body_of(sql):
    """The SELECT after 'CREATE OR REPLACE VIEW <name> AS'."""
    return sql.split(" AS\n", 1)[1].strip() if " AS\n" in sql else sql.split(" AS ", 1)[1].strip()


existing = {}
for page in athena.get_paginator("list_named_queries").paginate():
    for qid in page["NamedQueryIds"]:
        nq = athena.get_named_query(NamedQueryId=qid)["NamedQuery"]
        existing[nq["Name"]] = qid

for path in sorted(glob.glob(os.path.join(os.path.dirname(__file__), "*.sql"))):
    sql = open(path).read()
    view = sql.split("VIEW", 1)[1].split("AS", 1)[0].strip()
    name = view.split(".")[-1]
    select = body_of(sql)
    description = sql.split("CREATE", 1)[0].replace("--", "").strip()
    print(f"\n== {name}")

    # 1. The Athena view. Real Athena keeps it in Glue. Floci accepts the
    #    statement but does not persist views, so this is best-effort.
    run(sql)

    # 2. The saved query, replaced if it already exists so reruns do not stack
    #    duplicates.
    if name in existing:
        athena.delete_named_query(NamedQueryId=existing[name])
    athena.create_named_query(Name=name, Description=description[:1000],
                              Database="gold", QueryString=select)
    print("  saved query created")

    # 3. Run the query and show the result.
    show(run(select + "\nLIMIT 12" if "LIMIT" not in select.upper() else select))
