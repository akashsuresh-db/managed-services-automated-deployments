# Databricks notebook source
# MAGIC %md
# MAGIC # Attach access policies to every client catalog (run as deploy_sp, the IaC identity)
# MAGIC Idempotent; runs before every build so a new client's tables are created **closed**.
# MAGIC
# MAGIC | Policy | Row filter | Applies to tables |
# MAGIC |---|---|---|
# MAGIC | A `fp_block_unreleased` | `gov.sec.deny_all()` | without a release_status tag |
# MAGIC | B `fp_client_rls` | `gov.sec.client_filter(<client_scope column>)` | release_status = client_rls |
# MAGIC | S `fp_support_only` | `gov.sec.support_only()` | release_status = support (the support schema) |
# MAGIC
# MAGIC Every policy exempts the duty service principals and gov_admins (pipeline run-as
# MAGIC identities must be exempt so pipelines never store filtered data).

# COMMAND ----------
import json

P = ["gov_catalog", "gov_schema", "clients", "container", "exempt", "support_all"]
for p in P:
    dbutils.widgets.text(p, "")
g = {p: dbutils.widgets.get(p) for p in P}
sec = f"`{g['gov_catalog']}`.`{g['gov_schema']}`"
q = lambda names: ", ".join(f"`{n}`" for n in names if n)  # noqa: E731
exempt = [x for x in g["exempt"].split(",") if x]
clients = json.loads(g["clients"] or "{}")
released = ("has_tag_value('release_status', 'client_rls') OR has_tag_value('release_status', 'open') "
            "OR has_tag_value('release_status', 'support')")

# Catalog mode: policies on each client catalog (covering its finance and support schemas).
# Schema mode: clients share the zone catalog, so policies go on each client's two schemas.
if g["container"] == "schema":
    targets = [f"SCHEMA `{c['catalog']}`.`{s}`" for c in clients.values() for s in (c["schema"], c["support"])]
else:
    targets = sorted({f"CATALOG `{c['catalog']}`" for c in clients.values()})

# COMMAND ----------
for on in targets:
    spark.sql(f"""CREATE OR REPLACE POLICY fp_block_unreleased ON {on}
COMMENT 'Policy A: closed by default. A table without a release tag returns no rows to people.'
ROW FILTER {sec}.deny_all
TO `account users` EXCEPT {q(exempt)}
FOR TABLES WHEN NOT ({released})""")
    spark.sql(f"""CREATE OR REPLACE POLICY fp_client_rls ON {on}
COMMENT 'Policy B: rows of released client tables are filtered to the reader client group(s).'
ROW FILTER {sec}.client_filter
TO `account users` EXCEPT {q(exempt)}
FOR TABLES WHEN has_tag_value('release_status', 'client_rls')
MATCH COLUMNS has_tag_value('client_scope', 'client_id') AS c
USING COLUMNS (c)""")
    spark.sql(f"""CREATE OR REPLACE POLICY fp_support_only ON {on}
COMMENT 'Policy S: support tables are visible to support_active members only.'
ROW FILTER {sec}.support_only
TO `account users` EXCEPT {q(exempt + [g['support_all']])}
FOR TABLES WHEN has_tag_value('release_status', 'support')""")
    print(f"policies A, B, S attached to {on}")
for c in clients.values():
    spark.sql(f"ALTER SCHEMA `{c['catalog']}`.`{c['support']}` SET TAGS ('release_status' = 'support')")
