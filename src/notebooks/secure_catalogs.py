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
for p in ["gov_catalog", "gov_schema", "catalogs", "support_schema", "exempt", "support_all"]:
    dbutils.widgets.text(p, "")
g = {p: dbutils.widgets.get(p) for p in ["gov_catalog", "gov_schema", "catalogs", "support_schema", "exempt", "support_all"]}
sec = f"`{g['gov_catalog']}`.`{g['gov_schema']}`"
q = lambda names: ", ".join(f"`{n}`" for n in names if n)  # noqa: E731
exempt = [x for x in g["exempt"].split(",") if x]
released = ("has_tag_value('release_status', 'client_rls') OR has_tag_value('release_status', 'open') "
            "OR has_tag_value('release_status', 'support')")

# COMMAND ----------
for cat in [c for c in g["catalogs"].split(",") if c]:
    spark.sql(f"""CREATE OR REPLACE POLICY fp_block_unreleased ON CATALOG `{cat}`
COMMENT 'Policy A: closed by default. A table without a release tag returns no rows to people.'
ROW FILTER {sec}.deny_all
TO `account users` EXCEPT {q(exempt)}
FOR TABLES WHEN NOT ({released})""")
    spark.sql(f"""CREATE OR REPLACE POLICY fp_client_rls ON CATALOG `{cat}`
COMMENT 'Policy B: rows of released client tables are filtered to the reader client group(s).'
ROW FILTER {sec}.client_filter
TO `account users` EXCEPT {q(exempt)}
FOR TABLES WHEN has_tag_value('release_status', 'client_rls')
MATCH COLUMNS has_tag_value('client_scope', 'client_id') AS c
USING COLUMNS (c)""")
    spark.sql(f"""CREATE OR REPLACE POLICY fp_support_only ON CATALOG `{cat}`
COMMENT 'Policy S: support tables are visible to support_active members only.'
ROW FILTER {sec}.support_only
TO `account users` EXCEPT {q(exempt + [g['support_all']])}
FOR TABLES WHEN has_tag_value('release_status', 'support')""")
    spark.sql(f"ALTER SCHEMA `{cat}`.`{g['support_schema']}` SET TAGS ('release_status' = 'support')")
    print(f"policies A, B, S attached to {cat}")
