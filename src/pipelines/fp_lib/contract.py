"""
Canonical silver contract shared by ALL clients.

Bronze is client-specific (raw source shape). Silver must match this contract exactly,
whatever the source, so the common gold metric views and every Genie space/dashboard work
unchanged for every client.
Every silver table carries exactly one client column, `client`, which the release job
tags client_scope = client_id (Secure by Design, Policy B).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (DateType, DecimalType, StringType, StructField,
                               StructType, TimestampType)

from fp_lib.contract_spec import CLIENT_COLUMN, CONTRACT_SPEC, KEYS, SYSTEM_COLUMNS_SPEC  # noqa: E402

AMOUNT = DecimalType(18, 2)
ACCOUNT_CATEGORIES = ("REVENUE", "COGS", "OPEX", "OTHER")
_TYPES = {"string": StringType(), "date": DateType(), "decimal": AMOUNT}
CONTRACTS: dict[str, StructType] = {
    e: StructType([StructField(n, _TYPES[t], nullable) for n, t, nullable in cols])
    for e, cols in CONTRACT_SPEC.items()
}
_TYPES_SYS = {**_TYPES, "timestamp": TimestampType()}
SYSTEM_COLUMNS = [StructField(n, _TYPES_SYS[t], nullable) for n, t, nullable in SYSTEM_COLUMNS_SPEC]

EXPECTATIONS = {
    "gl_entries": {
        "valid_key": "entry_id IS NOT NULL",
        "valid_date": "posting_date IS NOT NULL",
        "valid_amount": "amount IS NOT NULL",
        "valid_category": "account_category IN ('REVENUE','COGS','OPEX','OTHER')",
    },
    "ap_invoices": {
        "valid_key": "invoice_id IS NOT NULL",
        "valid_dates": "invoice_date IS NOT NULL AND due_date IS NOT NULL",
        "valid_amount": "amount IS NOT NULL AND amount >= 0",
        "valid_status": "status IN ('OPEN','PAID')",
    },
}


def silver_schema(entity: str) -> StructType:
    return StructType(CONTRACTS[entity].fields + SYSTEM_COLUMNS)


def enforce(df: DataFrame, entity: str, client_id: str, source_type: str) -> DataFrame:
    """Cast + order to the contract and stamp system columns. Fails on a missing column."""
    missing = [f.name for f in CONTRACTS[entity].fields if f.name not in df.columns]
    if missing:
        raise ValueError(f"[{client_id}] {entity} conform is missing contract columns {missing}")
    cols: list[Column] = [F.col(f.name).cast(f.dataType).alias(f.name) for f in CONTRACTS[entity].fields]
    ingested = F.col("_ingested_at") if "_ingested_at" in df.columns else F.current_timestamp()
    return df.select(*cols, F.lit(client_id).alias(CLIENT_COLUMN),
                     F.lit(source_type).alias("source_type"),
                     ingested.cast(TimestampType()).alias("_ingested_at"))


def latest_per_key(df: DataFrame, entity: str, sequence_by: str = "_ingested_at") -> DataFrame:
    """Keep the latest version of each business key (handles re-sent / CDC rows)."""
    from pyspark.sql.window import Window
    w = Window.partitionBy(KEYS[entity]).orderBy(F.col(sequence_by).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def from_mapping(bronze: DataFrame, entity: str, spec: dict, client_id: str,
                 source_type: str, currency: str) -> DataFrame:
    """
    Generic conform: each contract column is a SQL expression over the bronze columns,
    declared per client in config/mappings/<client>.yml (flex-field mapping).
      spec = {columns: {col: expr}, sequence_by: expr?, delete_when: expr?}
    """
    exprs = dict(spec["columns"])
    exprs.setdefault("currency", f"'{currency}'")
    df = bronze
    if spec.get("delete_when"):
        df = df.withColumn("_is_deleted", F.expr(spec["delete_when"]))
    df = df.withColumn("_seq", F.expr(spec.get("sequence_by", "_ingested_at")))
    projected = df.select(*[F.expr(e).alias(c) for c, e in exprs.items()],
                          "_ingested_at", "_seq",
                          *(["_is_deleted"] if spec.get("delete_when") else []))
    projected = latest_per_key(projected, entity, "_seq")
    if spec.get("delete_when"):
        projected = projected.filter(~F.col("_is_deleted"))
    return enforce(projected, entity, client_id, source_type)
