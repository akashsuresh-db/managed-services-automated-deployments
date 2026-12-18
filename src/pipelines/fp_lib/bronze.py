"""Auto Loader helper used by every bronze module."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from fp_lib.config import ClientContext


def autoload(spark, c: ClientContext, entity: str, fmt: str | None = None,
             extra: dict | None = None) -> DataFrame:
    opts = {"cloudFiles.format": fmt or c.landing_format,
            "cloudFiles.inferColumnTypes": "false",
            "cloudFiles.schemaEvolutionMode": "rescue",
            **c.reader_options, **(extra or {})}
    return (spark.readStream.format("cloudFiles").options(**opts).load(c.landing(entity))
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp()))


def bronze_props(c: ClientContext, entity: str) -> dict:
    return {"fp.client_id": c.client_id, "fp.layer": "bronze", "fp.entity": entity,
            "fp.source_type": c.source_type, "quality": "bronze",
            # source systems (SQL Server datetime2, pandas extracts) often deliver
            # timezone-naive timestamps -> TIMESTAMP_NTZ needs the Delta feature enabled
            "delta.feature.timestampNtz": "supported"}
