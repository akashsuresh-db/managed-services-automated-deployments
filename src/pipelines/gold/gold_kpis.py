"""
GOLD · common KPI layer — IDENTICAL code for every client.
Reads only the canonical silver contract, so every client's gold tables have the same
names, columns and types (checked by src/notebooks/isolation_checks.py).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from fp_lib import ctx

c = ctx(spark)  # noqa: F821
PROPS = {"fp.client_id": c.client_id, "fp.layer": "gold", "quality": "gold"}


def _sum_cat(cat: str):
    return F.sum(F.when(F.col("account_category") == cat, F.col("amount")).otherwise(0)).cast("decimal(18,2)")


@dp.materialized_view(comment=f"Monthly P&L by legal entity · {c.client_name}", table_properties=PROPS)
def gold_pnl_monthly():
    gl = spark.read.table("silver_gl_entries")  # noqa: F821
    return (gl.groupBy("client_id", F.date_format("posting_date", "yyyy-MM").alias("fiscal_period"),
                       "entity_code", "currency")
            .agg(_sum_cat("REVENUE").alias("revenue"), _sum_cat("COGS").alias("cogs"),
                 _sum_cat("OPEX").alias("opex"), _sum_cat("OTHER").alias("other_expense"),
                 F.count("*").alias("line_count"))
            .withColumn("gross_margin", (F.col("revenue") - F.col("cogs")).cast("decimal(18,2)"))
            .withColumn("net_income", (F.col("gross_margin") - F.col("opex") - F.col("other_expense"))
                        .cast("decimal(18,2)")))


@dp.materialized_view(comment=f"Open AP by ageing bucket · {c.client_name}", table_properties=PROPS)
def gold_ap_aging():
    ap = spark.read.table("silver_ap_invoices").filter("status = 'OPEN'")  # noqa: F821
    days = F.datediff(F.current_date(), F.col("due_date"))
    bucket = (F.when(days <= 0, "0 Current").when(days <= 30, "1 1-30").when(days <= 60, "2 31-60")
              .when(days <= 90, "3 61-90").otherwise("4 90+"))
    return (ap.withColumn("aging_bucket", bucket)
            .groupBy("client_id", "aging_bucket", "currency")
            .agg(F.sum("amount").cast("decimal(18,2)").alias("open_amount"),
                 F.count("*").alias("invoice_count"))
            .withColumn("as_of_date", F.current_date()))


@dp.materialized_view(comment=f"Monthly KPI summary · {c.client_name}", table_properties=PROPS)
def gold_kpi_monthly():
    pnl = (spark.read.table("gold_pnl_monthly")  # noqa: F821
           .groupBy("client_id", "fiscal_period", "currency")
           .agg(*[F.sum(x).cast("decimal(18,2)").alias(x)
                  for x in ("revenue", "cogs", "opex", "gross_margin", "net_income")]))
    ap = (spark.read.table("silver_ap_invoices")  # noqa: F821
          .withColumn("fiscal_period", F.date_format("invoice_date", "yyyy-MM"))
          .groupBy("fiscal_period")
          .agg(F.sum("amount").cast("decimal(18,2)").alias("ap_invoiced"),
               F.avg(F.when(F.col("paid_date").isNotNull(),
                            F.datediff("paid_date", "invoice_date"))).cast("double").alias("avg_days_to_pay"),
               F.avg(F.when(F.col("paid_date").isNotNull(),
                            (F.col("paid_date") <= F.col("due_date")).cast("int")))
               .cast("double").alias("on_time_payment_rate")))
    ratio = lambda a, b: F.round(F.col(a) / F.nullif(F.col(b), F.lit(0)), 4).cast("double")  # noqa: E731
    return (pnl.join(ap, "fiscal_period", "left")
            .select("client_id", "fiscal_period", "currency", "revenue", "cogs", "opex",
                    "gross_margin", "net_income",
                    ratio("gross_margin", "revenue").alias("gross_margin_pct"),
                    ratio("net_income", "revenue").alias("net_margin_pct"),
                    ratio("opex", "revenue").alias("opex_ratio"),
                    "ap_invoiced", "avg_days_to_pay", "on_time_payment_rate"))
