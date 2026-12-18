# Databricks notebook source
# MAGIC %md
# MAGIC # Platform setup (shared schema)
# MAGIC Creates the control table, run log, isolation results and the routing view used by the
# MAGIC Finance Pulse backend. Idempotent; runs first in every orchestrator run.

# COMMAND ----------
dbutils.widgets.text("common_catalog", "")
dbutils.widgets.text("common_schema", "fp_common")
dbutils.widgets.text("active_clients", "")
cat, sch = dbutils.widgets.get("common_catalog"), dbutils.widgets.get("common_schema")
active = [x for x in dbutils.widgets.get("active_clients").split(",") if x]
fq = lambda t: f"`{cat}`.`{sch}`.`{t}`"

# COMMAND ----------
spark.sql(f"""CREATE TABLE IF NOT EXISTS {fq('client_registry')} (
  client_id STRING NOT NULL, client_name STRING, catalog_name STRING, schema_name STRING,
  source_type STRING, ingestion STRING, group_name STRING, entities STRING, currency STRING,
  benchmark_opt_in BOOLEAN, pipeline_id STRING, genie_space_id STRING, dashboard_id STRING,
  landing_path STRING, config_hash STRING, status STRING,
  onboarded_at TIMESTAMP, updated_at TIMESTAMP,
  b2b_group STRING, zone STRING, cloud STRING, tenant STRING, env STRING, release STRING,
  CONSTRAINT client_registry_pk PRIMARY KEY (client_id))
COMMENT 'Finance Pulse control table: client -> objects. Source of truth is config/clients.yml.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {fq('isolation_check_results')} (
  run_id STRING, checked_at TIMESTAMP, client_id STRING, check_name STRING,
  passed BOOLEAN, detail STRING)""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {fq('pipeline_run_log')} (
  run_id STRING, logged_at TIMESTAMP, client_id STRING, pipeline_id STRING,
  update_id STRING, state STRING, started_at TIMESTAMP, cause STRING)""")

# Routing layer: the backend queries this view WITH THE USER'S TOKEN, so each user only
# ever resolves the client(s) whose group they belong to.
spark.sql(f"""CREATE OR REPLACE VIEW {fq('v_my_client')}
COMMENT 'Routing: resolves the calling user to their client objects (group membership).'
AS SELECT client_id, client_name, catalog_name, schema_name, genie_space_id, dashboard_id
FROM {fq('client_registry')}
WHERE status = 'ACTIVE' AND ((group_name <> '' AND is_account_group_member(group_name))
                          OR (b2b_group <> '' AND is_account_group_member(b2b_group)))""")

# COMMAND ----------
# Clients no longer active in THIS zone/env (offboarded, paused, or moved to another
# cloud) are marked INACTIVE; config/clients.yml is the source of truth.
ids = ",".join(f"'{c}'" for c in active) or "''"
spark.sql(f"""UPDATE {fq('client_registry')} SET status = 'INACTIVE', updated_at = current_timestamp()
              WHERE client_id NOT IN ({ids}) AND status <> 'INACTIVE'""")
display(spark.table(fq("client_registry")))
