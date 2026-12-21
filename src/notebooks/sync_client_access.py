# Databricks notebook source
# MAGIC %md
# MAGIC # Sync gov.sec.client_access from config/clients.yml (run as access_sp)
# MAGIC The bundle passes the client -> group(s) mapping of every client placed in this
# MAGIC zone/env. Rows of this zone/env that are no longer in the mapping (offboarded or
# MAGIC moved clients) are deleted, so their groups stop matching `client_filter` at once.
# MAGIC Rows are keyed by client, group, zone and env, so zones and environments that share a
# MAGIC metastore (and therefore gov.sec) never overwrite each other's rows.

# COMMAND ----------
import json
P = ["gov_catalog", "gov_schema", "zone", "env", "access", "use_catalog"]
for p in P:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in P}
table = f"`{a['gov_catalog']}`.`{a['gov_schema']}`.client_access"
rows = [(client, group, a["zone"], a["env"]) for client, groups in json.loads(a["access"] or "{}").items()
        for group in groups]

# COMMAND ----------
spark.createDataFrame(rows, "client string, group_name string, zone string, env string") \
     .createOrReplaceTempView("wanted")
spark.sql(f"""MERGE INTO {table} t USING wanted s
ON t.client = s.client AND t.group_name = s.group_name AND t.zone = s.zone AND t.env = s.env
WHEN MATCHED THEN UPDATE SET source = 'clients.yml', updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (client, group_name, zone, env, source, updated_at)
  VALUES (s.client, s.group_name, s.zone, s.env, 'clients.yml', current_timestamp())
WHEN NOT MATCHED BY SOURCE AND t.zone = '{a['zone']}' AND t.env = '{a['env']}' AND t.source = 'clients.yml'
  THEN DELETE""")
# Schema mode: clients share the zone catalog, so each client group needs USE CATALOG on it
# (no data access by itself; the client schema grants decide what the group reads).
if a["use_catalog"]:
    for group in sorted({grp for _, grp, _, _ in rows}):
        spark.sql(f"GRANT USE CATALOG ON CATALOG `{a['use_catalog']}` TO `{group}`")

display(spark.table(table).where(f"zone = '{a['zone']}' AND env = '{a['env']}'").orderBy("client"))
