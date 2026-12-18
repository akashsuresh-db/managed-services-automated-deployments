"""
SILVER · CUSTOM conform for client Fabrikam Logistics · gl_entries.

Why custom: the SFTP ledger export has separate Debit/Credit columns in European number
format ("1.234,50"), dd/MM/yyyy dates and legacy ledger codes (L-REV-01 ...) that must be
re-keyed to the Finance Pulse chart of accounts. A column mapping cannot express the
re-keying table, so this module is referenced from clients.yml:
    conform: {gl_entries: custom/fabrikam_logistics_gl_entries.py}
It MUST emit the canonical contract (fp_lib.contract.enforce fails the update otherwise).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from fp_lib import ctx
from fp_lib.contract import EXPECTATIONS, enforce, latest_per_key, silver_schema

c = ctx(spark)  # noqa: F821
ENTITY = "gl_entries"

# Legacy ledger -> (Finance Pulse account code, category)
LEGACY_COA = {
    "L-REV-01": ("4000", "REVENUE"), "L-REV-02": ("4100", "REVENUE"),
    "L-COS-01": ("5000", "COGS"),    "L-COS-02": ("5100", "COGS"),
    "L-ADM-01": ("6000", "OPEX"),    "L-ADM-02": ("6100", "OPEX"),
    "L-FIN-01": ("7000", "OTHER"),
}


def eu_decimal(col: str):
    return F.regexp_replace(F.regexp_replace(F.coalesce(F.col(col), F.lit("0")), r"\.", ""), ",", ".") \
        .cast("decimal(18,2)")


@dp.materialized_view(name=f"silver_{ENTITY}", comment=f"Conformed GL (custom) · {c.client_name}",
                      table_properties={"fp.client_id": c.client_id, "fp.layer": "silver",
                                        "fp.entity": ENTITY, "fp.conform": "custom", "quality": "silver"},
                      schema=silver_schema(ENTITY))
@dp.expect_all_or_drop(EXPECTATIONS[ENTITY])
def silver_gl_entries():
    coa = spark.createDataFrame(  # noqa: F821
        [(k, v[0], v[1]) for k, v in LEGACY_COA.items()], "legacy_ledger string, account_code string, account_category string")
    raw = spark.read.table(f"bronze_{ENTITY}")  # noqa: F821
    df = (raw.join(F.broadcast(coa), raw["Ledger"] == coa["legacy_ledger"], "left")
          .withColumn("debit", eu_decimal("Debit")).withColumn("credit", eu_decimal("Credit"))
          .select(F.col("Voucher").alias("entry_id"),
                  F.col("Entity").alias("entity_code"),
                  F.to_date("Date", "dd/MM/yyyy").alias("posting_date"),
                  F.coalesce("account_code", F.col("Ledger")).alias("account_code"),
                  F.coalesce("account_category", F.lit("UNMAPPED")).alias("account_category"),
                  F.col("Dept").alias("cost_center"),
                  F.when(F.col("account_category") == "REVENUE", F.col("credit") - F.col("debit"))
                   .otherwise(F.col("debit") - F.col("credit")).alias("amount"),
                  F.coalesce(F.col("Ccy"), F.lit(c.currency)).alias("currency"),
                  "_ingested_at"))
    return enforce(latest_per_key(df, ENTITY), ENTITY, c.client_id, c.source_type)
