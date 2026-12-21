"""
BRONZE · REST API (paginated JSON envelopes written by src/ingest/rest_api.py (direct connection)).
Landing: <landing>/rest_api/<entity>/page_*.json  — {"page": n, "next": url|null, "data": [record...]}
Records keep their nested shape in bronze (e.g. account.code, amount.value).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from fp_lib import ctx
from fp_lib.bronze import autoload, bronze_props

c = ctx(spark)  # noqa: F821


def define(entity: str):
    @dp.table(name=f"bronze_{entity}", comment=f"Raw REST API records · {c.client_name} · {entity}",
              table_properties=bronze_props(c, entity))
    def _bronze():
        env = autoload(spark, c, entity)  # noqa: F821
        return (env.select(F.col("page").alias("api_page"), F.explode("data").alias("rec"),
                           "_source_file", "_ingested_at")
                .select("api_page", "rec.*", "_source_file", "_ingested_at"))


for e in c.entities:
    define(e)
