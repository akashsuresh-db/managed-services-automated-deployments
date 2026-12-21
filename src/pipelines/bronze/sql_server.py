"""
BRONZE · SQL Server ERP.
Production : Lakeflow Connect gateway + ingestion pipeline maintain lfc_<entity> streaming
             tables (CDC applied) in the client schema; bronze streams from them.
Direct     : src/ingest/jdbc_extract.py lands incremental JDBC extracts in the file-drop layout below.
File drop  : CDC-style Parquet extracts land in <landing>/sql_server/<entity>/ with
             __op (I/U/D) and __lsn columns, as a CDC export delivers them.
"""
from pyspark import pipelines as dp

from fp_lib import ctx
from fp_lib.bronze import autoload, bronze_props

c = ctx(spark)  # noqa: F821


def define(entity: str):
    @dp.table(name=f"bronze_{entity}", comment=f"Raw SQL Server rows · {c.client_name} · {entity}",
              table_properties=bronze_props(c, entity))
    def _bronze():
        if c.ingestion == "lakeflow_connect":
            from pyspark.sql import functions as F
            return (spark.readStream.option("skipChangeCommits", "true")  # noqa: F821
                    .table(f"lfc_{entity}")
                    .withColumn("__op", F.lit("U")).withColumn("__lsn", F.lit(None).cast("string"))
                    .withColumn("_source_file", F.lit(f"lfc_{entity}"))
                    .withColumn("_ingested_at", F.current_timestamp()))
        return autoload(spark, c, entity)  # noqa: F821


for e in c.entities:
    define(e)
