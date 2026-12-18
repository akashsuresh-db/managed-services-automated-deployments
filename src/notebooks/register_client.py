# Databricks notebook source
# MAGIC %md
# MAGIC # Register client (first task of every client lane)
# MAGIC Upserts the client into the control table with the IDs of the objects the bundle just
# MAGIC deployed, and prepares the landing folders. A new client in `clients.yml` therefore
# MAGIC appears here on its first run with no manual step.

# COMMAND ----------
P = ["client_id", "client_name", "catalog", "schema", "common_catalog", "common_schema", "source_type",
     "ingestion", "group_name", "entities", "currency", "benchmark_opt_in", "pipeline_id",
     "genie_space_id", "dashboard_id", "landing_path", "config_hash",
     "b2b_group", "zone", "cloud", "tenant", "env", "release"]
for p in P:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in P}
registry = f"`{a['common_catalog']}`.`{a['common_schema']}`.client_registry"

# COMMAND ----------
for e in a["entities"].split(","):
    dbutils.fs.mkdirs(f"{a['landing_path']}/{a['source_type']}/{e}")

row = {**{k: a[k] for k in P if k not in ("catalog", "schema", "common_catalog", "common_schema")},
       "catalog_name": a["catalog"], "schema_name": a["schema"],
       "benchmark_opt_in": a["benchmark_opt_in"] == "true"}
spark.createDataFrame([row]).createOrReplaceTempView("incoming")
spark.sql(f"""MERGE INTO {registry} t USING incoming s ON t.client_id = s.client_id
WHEN MATCHED THEN UPDATE SET
  client_name = s.client_name, catalog_name = s.catalog_name, schema_name = s.schema_name,
  source_type = s.source_type, ingestion = s.ingestion, group_name = s.group_name,
  entities = s.entities, currency = s.currency, benchmark_opt_in = s.benchmark_opt_in,
  pipeline_id = s.pipeline_id, genie_space_id = s.genie_space_id, dashboard_id = s.dashboard_id,
  landing_path = s.landing_path, config_hash = s.config_hash, status = 'ACTIVE',
  b2b_group = s.b2b_group, zone = s.zone, cloud = s.cloud, tenant = s.tenant, env = s.env,
  release = s.release,
  updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (client_id, client_name, catalog_name, schema_name, source_type,
  ingestion, group_name, entities, currency, benchmark_opt_in, pipeline_id, genie_space_id,
  dashboard_id, landing_path, config_hash, status, onboarded_at, updated_at,
  b2b_group, zone, cloud, tenant, env, release)
VALUES (s.client_id, s.client_name, s.catalog_name, s.schema_name, s.source_type, s.ingestion,
  s.group_name, s.entities, s.currency, s.benchmark_opt_in, s.pipeline_id, s.genie_space_id,
  s.dashboard_id, s.landing_path, s.config_hash, 'ACTIVE', current_timestamp(), current_timestamp(),
  s.b2b_group, s.zone, s.cloud, s.tenant, s.env, s.release)""")
print(f"registered {a['client_id']} -> {a['catalog']}.{a['schema']} in {a['zone']}/{a['env']}")
