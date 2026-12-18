"""
BRONZE · SFTP CSV drops (semicolon-delimited, header row, all columns as strings).
Production : Lakeflow Connect SFTP connector or SFTP -> cloud storage sync read by Auto Loader.
Landing    : <landing>/sftp_csv/<entity>/<entity>_YYYYMMDD.csv
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from fp_lib import ctx
from fp_lib.bronze import autoload, bronze_props

c = ctx(spark)  # noqa: F821


def define(entity: str):
    @dp.table(name=f"bronze_{entity}", comment=f"Raw SFTP CSV rows · {c.client_name} · {entity}",
              table_properties=bronze_props(c, entity))
    def _bronze():
        return (autoload(spark, c, entity)  # noqa: F821
                .withColumn("_file_date", F.regexp_extract("_source_file", r"_(\d{8})\d*\.csv$", 1)))


for e in c.entities:
    define(e)
