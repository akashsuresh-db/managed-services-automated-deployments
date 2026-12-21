"""
SILVER · generic, mapping-driven conform (used by every client).
For each licensed entity not overridden by a custom module, projects bronze onto the
canonical contract using the client's mapping (config/mappings/<client>.yml).
Entities the client does not license get an EMPTY table with the contract schema,
so the gold metric views, Genie spaces and dashboards have the same shape for all clients.
"""
from pyspark import pipelines as dp

from fp_lib import ctx
from fp_lib.contract import CONTRACTS, EXPECTATIONS, from_mapping, silver_schema

c = ctx(spark)  # noqa: F821


def silver_props(entity: str) -> dict:
    return {"fp.client": c.client_id, "fp.layer": "silver", "fp.entity": entity, "quality": "silver"}


def define_mapped(entity: str):
    @dp.materialized_view(name=f"silver_{entity}", comment=f"Conformed {entity} · {c.client_name}",
                          table_properties=silver_props(entity), schema=silver_schema(entity))
    @dp.expect_all_or_drop(EXPECTATIONS[entity])
    def _silver():
        bronze = spark.read.table(f"bronze_{entity}")  # noqa: F821
        return from_mapping(bronze, entity, c.mapping[entity], c.client_id, c.source_type, c.currency)


def define_empty(entity: str):
    @dp.materialized_view(name=f"silver_{entity}",
                          comment=f"{entity} not licensed for {c.client_name}: empty, contract shape",
                          table_properties=silver_props(entity), schema=silver_schema(entity))
    def _silver():
        return spark.createDataFrame([], silver_schema(entity))  # noqa: F821


for e in CONTRACTS:
    if e in c.custom_entities:
        continue  # defined by silver/custom/<module>.py
    (define_mapped if e in c.entities else define_empty)(e)
