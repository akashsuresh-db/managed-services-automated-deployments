"""
BRONZE · SharePoint lists (Microsoft Graph API shape).
Landing: <landing>/sharepoint_list/<entity>/page_*.json  — one Graph page per file:
  {"@odata.nextLink": "...", "value": [{"id": "17", "lastModifiedDateTime": "...", "fields": {...}}]}
Bronze keeps the list item fields as delivered (raw, client-specific column names).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from fp_lib import ctx
from fp_lib.bronze import autoload, bronze_props

c = ctx(spark)  # noqa: F821  (spark is injected by the pipeline runtime)


def define(entity: str):
    @dp.table(name=f"bronze_{entity}", comment=f"Raw SharePoint list items · {c.client_name} · {entity}",
              table_properties=bronze_props(c, entity))
    def _bronze():
        pages = autoload(spark, c, entity)  # noqa: F821
        return (pages.select(F.explode("value").alias("item"), "_source_file", "_ingested_at")
                .select(F.col("item.id").alias("sp_item_id"),
                        F.col("item.lastModifiedDateTime").alias("sp_modified_at"),
                        "item.fields.*", "_source_file", "_ingested_at"))


for e in c.entities:
    define(e)
