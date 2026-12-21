# Databricks notebook source
# MAGIC %md
# MAGIC # Governance setup (once per metastore · run as gov_sp, a member of gov_admins)
# MAGIC Creates the `gov.sec` objects that every client catalog's access policies use:
# MAGIC * `client_access` — which account group may read which client (written by access_sp)
# MAGIC * `support_access` — time-boxed support grants, with ticket and expiry (written by access_sp)
# MAGIC * `client_filter(client)` — Policy B: TRUE when the reader is in a group mapped to `client`
# MAGIC * `deny_all()` — Policy A: always FALSE (tables without a release tag show no rows)
# MAGIC * `support_only()` — Policy S: TRUE for members of the support_active group
# MAGIC
# MAGIC Prerequisite (account admin, once per account): governed tags `client_scope` and
# MAGIC `release_status` with the values in `config/release.yml`, and ASSIGN on both granted
# MAGIC only to the deploy and release service principals and gov_admins.

# COMMAND ----------
P = ["gov_catalog", "gov_schema", "support_active", "gov_admins", "access_sp", "release_sp", "deploy_sp", "storage_root"]
for p in P:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in P}
sec = f"`{a['gov_catalog']}`.`{a['gov_schema']}`"

# COMMAND ----------
managed = f" MANAGED LOCATION '{a['storage_root']}'" if a["storage_root"] else ""
# Schema mode keeps gov.sec in the existing zone catalog: create the catalog only if missing.
created_catalog = not spark.sql(f"SHOW CATALOGS LIKE '{a['gov_catalog']}'").collect()
if created_catalog:
    spark.sql(f"CREATE CATALOG `{a['gov_catalog']}`{managed} COMMENT 'Governance objects (gov_admins only)'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {sec} COMMENT 'Client access mapping and access-policy functions'")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {sec}.client_access (
  client STRING NOT NULL, group_name STRING NOT NULL, zone STRING NOT NULL, env STRING NOT NULL,
  source STRING, updated_at TIMESTAMP,
  CONSTRAINT client_access_pk PRIMARY KEY (client, group_name, zone, env))
COMMENT 'Group -> client mapping read by client_filter(). Written only by access_sp from config/clients.yml.'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {sec}.support_access (
  ticket_id STRING NOT NULL, client STRING NOT NULL, user_name STRING NOT NULL,
  granted_at TIMESTAMP, expires_at TIMESTAMP, revoked_at TIMESTAMP, status STRING, detail STRING)
COMMENT 'Time-boxed support access. Written only by access_sp (fp_support_access, fp_support_safety_net).'""")

spark.sql(f"""CREATE OR REPLACE FUNCTION {sec}.client_filter(client_value STRING)
RETURNS BOOLEAN
COMMENT 'Policy B row filter: the reader belongs to a group mapped to this client in client_access.'
RETURN EXISTS (SELECT 1 FROM {sec}.client_access a
               WHERE a.client = client_value AND is_account_group_member(a.group_name))""")

spark.sql(f"""CREATE OR REPLACE FUNCTION {sec}.deny_all()
RETURNS BOOLEAN
COMMENT 'Policy A row filter: unreleased tables return no rows to people.'
RETURN FALSE""")

spark.sql(f"""CREATE OR REPLACE FUNCTION {sec}.support_only()
RETURNS BOOLEAN
COMMENT 'Policy S row filter: support tables are visible to support_active members only.'
RETURN is_account_group_member('{a['support_active']}')""")

# COMMAND ----------
# Least privilege on the governance objects.
for stmt in [
    f"GRANT USE CATALOG ON CATALOG `{a['gov_catalog']}` TO `account users`",
    f"GRANT USE SCHEMA ON SCHEMA {sec} TO `account users`",
    *[f"GRANT EXECUTE ON FUNCTION {sec}.{f} TO `account users`" for f in ("client_filter", "deny_all", "support_only")],
    f"GRANT USE CATALOG ON CATALOG `{a['gov_catalog']}` TO `{a['access_sp']}`",
    f"GRANT USE SCHEMA ON SCHEMA {sec} TO `{a['access_sp']}`",
    f"GRANT SELECT, MODIFY ON TABLE {sec}.client_access TO `{a['access_sp']}`",
    f"GRANT SELECT, MODIFY ON TABLE {sec}.support_access TO `{a['access_sp']}`",
    f"GRANT USE CATALOG ON CATALOG `{a['gov_catalog']}` TO `{a['deploy_sp']}`",
    f"GRANT USE SCHEMA ON SCHEMA {sec} TO `{a['deploy_sp']}`",
    f"GRANT EXECUTE ON SCHEMA {sec} TO `{a['deploy_sp']}`",
    f"GRANT SELECT ON TABLE {sec}.client_access TO `{a['release_sp']}`",
    f"ALTER SCHEMA {sec} OWNER TO `{a['gov_admins']}`",
    # a catalog created here belongs to gov_admins; an existing zone catalog keeps its owner
    *([f"ALTER CATALOG `{a['gov_catalog']}` OWNER TO `{a['gov_admins']}`"] if created_catalog else []),
]:
    spark.sql(stmt)
print(f"governance objects ready in {a['gov_catalog']}.{a['gov_schema']}")
