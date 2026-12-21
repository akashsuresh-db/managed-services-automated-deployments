# Databricks notebook source
# MAGIC %md
# MAGIC # Governance audit (hourly · run as release_sp)
# MAGIC * **Recheck** — every table released as `client_rls` still has exactly one column tagged
# MAGIC   `client_scope = client_id`. If not, the release tag is removed and the run fails.
# MAGIC * **Tag changes by people** — governed-tag changes on client catalogs made by anyone other
# MAGIC   than the Finance Pulse service principals (audit system table).
# MAGIC * **Unmanaged catalogs** — catalogs created by anyone other than the deploy service principal.
# MAGIC * **Tables left closed** — tables older than `closed_hours` that still have no release tag.
# MAGIC
# MAGIC Findings are appended to `governance_findings`; any finding fails the run, which
# MAGIC sends the job's failure notification to the platform team.
# MAGIC Requires SELECT on `system.access.audit` for release_sp.

# COMMAND ----------
import datetime as dt, uuid
import json

P = ["common_catalog", "common_schema", "clients", "client_column", "service_principals",
     "deploy_sp", "closed_hours", "lookback_hours"]
for p in P:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in P}
clients = json.loads(a["clients"] or "{}")
catalogs = sorted({c["catalog"] for c in clients.values()})
# only the client schemas: in schema mode the zone catalog may hold other schemas too
schemas = sorted({s for c in clients.values() for s in (c["schema"], c["support"])})
schema_in = ",".join(f"'{s}'" for s in schemas) or "''"
sps = [s for s in a["service_principals"].split(",") if s]
in_list = lambda xs: ",".join(f"'{x}'" for x in xs) or "''"  # noqa: E731
run_id, now, findings = str(uuid.uuid4()), dt.datetime.utcnow(), []
add = lambda kind, obj, detail: findings.append((run_id, now, kind, obj, str(detail)[:2000]))  # noqa: E731

# COMMAND ----------
# Recheck released client tables.
for cat in catalogs:
    rel = spark.sql(f"""SELECT schema_name, table_name FROM `{cat}`.information_schema.table_tags
                        WHERE tag_name = 'release_status' AND tag_value = 'client_rls'
                          AND schema_name IN ({schema_in})""").collect()
    for r in rel:
        cols = [x.column_name for x in spark.sql(f"""SELECT column_name FROM `{cat}`.information_schema.column_tags
            WHERE schema_name = '{r.schema_name}' AND table_name = '{r.table_name}'
              AND tag_name = 'client_scope' AND tag_value = 'client_id'""").collect()]
        if len(cols) != 1:
            name = f"`{cat}`.`{r.schema_name}`.`{r.table_name}`"
            kind = spark.sql(f"SELECT table_type FROM `{cat}`.information_schema.tables WHERE table_schema = "
                             f"'{r.schema_name}' AND table_name = '{r.table_name}'").first().table_type
            ddl = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE"}.get(kind, "TABLE")
            spark.sql(f"ALTER {ddl} {name} UNSET TAGS ('release_status')")
            add("recheck_failed", name, f"client_scope columns {cols}; release removed")

# Tables still closed after N hours.
for cat in catalogs:
    closed = spark.sql(f"""SELECT t.table_schema, t.table_name FROM `{cat}`.information_schema.tables t
        LEFT JOIN `{cat}`.information_schema.table_tags g
          ON g.schema_name = t.table_schema AND g.table_name = t.table_name AND g.tag_name = 'release_status'
        LEFT JOIN `{cat}`.information_schema.schema_tags s
          ON s.schema_name = t.table_schema AND s.tag_name = 'release_status'
        WHERE t.table_schema IN ({schema_in}) AND g.tag_value IS NULL AND s.tag_value IS NULL
          AND t.table_name NOT LIKE 'bronze\\_%' AND t.table_name NOT LIKE 'lfc\\_%'
          AND t.created < current_timestamp() - INTERVAL {int(a['closed_hours'])} HOURS""").collect()
    for r in closed:
        add("closed_too_long", f"{cat}.{r.table_schema}.{r.table_name}", f"no release tag after {a['closed_hours']}h")

# COMMAND ----------
# Audit log: tag changes by people, catalogs created outside the deploy SP.
since = f"current_timestamp() - INTERVAL {int(a['lookback_hours'])} HOURS"
for r in spark.sql(f"""SELECT event_time, user_identity.email AS who, action_name,
        to_json(request_params) AS params FROM system.access.audit
    WHERE event_time >= {since} AND service_name = 'unityCatalog'
      AND (action_name ILIKE '%tag%' OR to_json(request_params) ILIKE '%SET TAGS%')
      AND user_identity.email NOT IN ({in_list(sps)})
      AND ({' OR '.join(f"to_json(request_params) ILIKE '%{c}%'" for c in catalogs) or 'false'})""").collect():
    add("tag_change_by_person", r.who, f"{r.event_time} {r.action_name} {r.params}")
for r in spark.sql(f"""SELECT event_time, user_identity.email AS who, request_params.name AS catalog
    FROM system.access.audit WHERE event_time >= {since} AND service_name = 'unityCatalog'
      AND action_name = 'createCatalog' AND user_identity.email <> '{a['deploy_sp']}'""").collect():
    add("catalog_created_outside_iac", r.catalog, f"{r.event_time} by {r.who}")

# COMMAND ----------
target = f"`{a['common_catalog']}`.`{a['common_schema']}`.governance_findings"
schema = "run_id string, found_at timestamp, kind string, object string, detail string"
spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({schema})")
if findings:
    spark.createDataFrame(findings, schema).write.mode("append").saveAsTable(target.replace("`", ""))
    display(spark.table(target).where(f"run_id = '{run_id}'"))
    raise AssertionError(f"{len(findings)} governance finding(s): {sorted({f[2] for f in findings})}")
print("no governance findings")
