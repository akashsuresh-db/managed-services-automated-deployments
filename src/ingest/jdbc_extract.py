# Databricks notebook source
# MAGIC %md
# MAGIC # Direct connection · JDBC database (`source_type: sql_server`, `ingestion: direct`)
# MAGIC For sources without a Lakeflow Connect connection: reads each table incrementally over
# MAGIC JDBC and lands Parquet extracts in the shape bronze expects (`__op`, `__lsn`).
# MAGIC Runs as `ingest_sp`. Credentials come only from the client's secret scope:
# MAGIC `username`, `password`.
# MAGIC
# MAGIC `clients.yml` → `direct:` keys: `url` (JDBC URL without credentials),
# MAGIC `tables {entity: schema.table}`, `watermark_column` (default `ModifiedAt`).
# MAGIC The high-water mark per entity is kept in `<landing>/_state/<entity>.json`.

# COMMAND ----------
import datetime
import json

from pyspark.sql import functions as F

PARAMS = ["client_id", "source_type", "landing_path", "entities", "secret_scope", "source"]
for p in PARAMS:
    dbutils.widgets.text(p, "")  # noqa: F821
a = {p: dbutils.widgets.get(p) for p in PARAMS}  # noqa: F821
src = json.loads(a["source"] or "{}")
secret = lambda k: dbutils.secrets.get(a["secret_scope"], k)  # noqa: E731,F821
wm_col = src.get("watermark_column", "ModifiedAt")
run_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")


def state_path(entity: str) -> str:
    return f"{a['landing_path']}/_state/{entity}.json"


def last_watermark(entity: str) -> str | None:
    try:
        return json.loads(dbutils.fs.head(state_path(entity)))["watermark"]  # noqa: F821
    except Exception:  # first run: full extract
        return None


# COMMAND ----------
for entity in a["entities"].split(","):
    table, wm = src["tables"][entity], last_watermark(entity)
    query = f"SELECT * FROM {table}" + (f" WHERE {wm_col} > '{wm}'" if wm else "")
    df = (spark.read.format("jdbc")  # noqa: F821
          .option("url", src["url"]).option("query", query)
          .option("user", secret("username")).option("password", secret("password"))
          .option("fetchsize", src.get("fetch_size", 10000)).load())
    df = df.withColumn("__op", F.lit("U")).withColumn("__lsn", F.lit(None).cast("string"))
    rows = df.count()
    if rows:
        df.write.mode("append").parquet(f"{a['landing_path']}/{a['source_type']}/{entity}/run_{run_ts}")
        top = df.agg(F.max(wm_col)).first()[0]
        dbutils.fs.put(state_path(entity), json.dumps({"watermark": str(top), "run": run_ts}), True)  # noqa: F821
    print(f"{a['client_id']} {entity}: {rows} rows since {wm or 'start'}")
