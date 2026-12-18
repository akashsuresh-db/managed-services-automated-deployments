# Databricks notebook source
# MAGIC %md
# MAGIC # Cross-client transformation -> shared catalog
# MAGIC Builds **approved, anonymised** aggregates from opted-in clients only
# MAGIC (`benchmark_opt_in: true` in clients.yml). Output holds percentiles per period,
# MAGIC never a client id or an amount, and only where at least `min_clients` contribute.
# MAGIC Ratios are used so that client currencies do not need conversion.

# COMMAND ----------
dbutils.widgets.text("common_catalog", "")
dbutils.widgets.text("common_schema", "fp_common")
dbutils.widgets.text("min_clients", "3")
cat, sch = dbutils.widgets.get("common_catalog"), dbutils.widgets.get("common_schema")
k = int(dbutils.widgets.get("min_clients"))
opted = spark.sql(f"SELECT catalog_name, schema_name FROM `{cat}`.`{sch}`.client_registry "
                  "WHERE status = 'ACTIVE' AND benchmark_opt_in").collect()
if len(opted) < k:
    # Benchmarks are per zone/env (data never crosses a metastore). A zone with fewer than
    # k opted-in clients (e.g. a single client moved to its own cloud) publishes nothing.
    spark.sql(f"DROP TABLE IF EXISTS `{cat}`.`{sch}`.benchmark_kpi_monthly")
    dbutils.notebook.exit(f"skipped: {len(opted)} opted-in client(s) in this zone, need >= {k}")

# COMMAND ----------
union = "\nUNION ALL\n".join(
    f"SELECT client_id, fiscal_period, gross_margin_pct, net_margin_pct, opex_ratio, on_time_payment_rate "
    f"FROM `{r.catalog_name}`.`{r.schema_name}`.gold_kpi_monthly" for r in opted)
metrics = ["gross_margin_pct", "net_margin_pct", "opex_ratio", "on_time_payment_rate"]
pct = ",\n  ".join(f"percentile_approx({m}, array(0.25, 0.5, 0.75)) AS {m}_p25_p50_p75" for m in metrics)
spark.sql(f"""CREATE OR REPLACE TABLE `{cat}`.`{sch}`.benchmark_kpi_monthly
COMMENT 'Anonymised cross-client KPI percentiles (opted-in clients, k >= {k}).' AS
SELECT fiscal_period, count(DISTINCT client_id) AS contributing_clients,
  {pct},
  current_timestamp() AS built_at
FROM ({union}) GROUP BY fiscal_period HAVING count(DISTINCT client_id) >= {k}""")
display(spark.table(f"`{cat}`.`{sch}`.benchmark_kpi_monthly").orderBy("fiscal_period"))
