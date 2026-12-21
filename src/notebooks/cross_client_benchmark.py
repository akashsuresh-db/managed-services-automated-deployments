# Databricks notebook source
# MAGIC %md
# MAGIC # Cross-client transformation -> shared catalog
# MAGIC Builds **approved, anonymised** aggregates from opted-in clients only
# MAGIC (`benchmark_opt_in: true` in clients.yml). Output holds percentiles per period,
# MAGIC never a client id or an amount, and only where at least `min_clients` contribute.
# MAGIC Ratios are used so that client currencies do not need conversion. Every ratio is read
# MAGIC through the client's gold metric views (`MEASURE()`), so the benchmark uses the same
# MAGIC KPI definitions as the client's dashboard and Genie space.

# COMMAND ----------
dbutils.widgets.text("common_catalog", "")
dbutils.widgets.text("common_schema", "fp_common")
dbutils.widgets.text("min_clients", "3")
cat, sch = dbutils.widgets.get("common_catalog"), dbutils.widgets.get("common_schema")
k = int(dbutils.widgets.get("min_clients"))
opted = spark.sql(f"SELECT client_id, catalog_name, schema_name FROM `{cat}`.`{sch}`.client_registry "
                  "WHERE status = 'ACTIVE' AND benchmark_opt_in").collect()
if len(opted) < k:
    # Benchmarks are per zone/env (data never crosses a metastore). A zone with fewer than
    # k opted-in clients (e.g. a single client moved to its own cloud) publishes nothing.
    spark.sql(f"DROP TABLE IF EXISTS `{cat}`.`{sch}`.benchmark_kpi_monthly")
    dbutils.notebook.exit(f"skipped: {len(opted)} opted-in client(s) in this zone, need >= {k}")

# COMMAND ----------
def per_client(r):
    base = f"`{r.catalog_name}`.`{r.schema_name}`"
    return f"""SELECT '{r.client_id}' AS client, p.fiscal_period, p.gross_margin_pct, p.net_margin_pct,
       p.opex_ratio, a.on_time_payment_rate
FROM (SELECT fiscal_period, MEASURE(gross_margin_pct) AS gross_margin_pct,
             MEASURE(net_margin_pct) AS net_margin_pct, MEASURE(opex_ratio) AS opex_ratio
      FROM {base}.finance_pnl GROUP BY fiscal_period) p
LEFT JOIN (SELECT fiscal_period, MEASURE(on_time_payment_rate) AS on_time_payment_rate
           FROM {base}.ap_payables GROUP BY fiscal_period) a USING (fiscal_period)"""

union = "\nUNION ALL\n".join(per_client(r) for r in opted)
metrics = ["gross_margin_pct", "net_margin_pct", "opex_ratio", "on_time_payment_rate"]
pct = ",\n  ".join(f"percentile_approx({m}, array(0.25, 0.5, 0.75)) AS {m}_p25_p50_p75" for m in metrics)
spark.sql(f"""CREATE OR REPLACE TABLE `{cat}`.`{sch}`.benchmark_kpi_monthly
COMMENT 'Anonymised cross-client KPI percentiles (opted-in clients, k >= {k}).' AS
SELECT fiscal_period, count(DISTINCT client) AS contributing_clients,
  {pct},
  current_timestamp() AS built_at
FROM ({union}) GROUP BY fiscal_period HAVING count(DISTINCT client) >= {k}""")
display(spark.table(f"`{cat}`.`{sch}`.benchmark_kpi_monthly").orderBy("fiscal_period"))
