# Databricks notebook source
# MAGIC %md
# MAGIC # Isolation + shape checks (every client, every run)
# MAGIC 1. **Artefacts** · each active client has its schema, silver and gold tables.
# MAGIC 2. **Same shape** · every client's gold tables have identical columns and types.
# MAGIC 3. **Containment** · a client's tables hold only that client's rows.
# MAGIC 4. **Grants** · a client group holds privileges on no other client's schema.
# MAGIC 5. **Genie scope** · each Genie space references only its own client's schema.
# MAGIC Results go to `isolation_check_results`; pipeline states to `pipeline_run_log`.
# MAGIC The task fails on any failed check, which blocks the cross-client benchmark.

# COMMAND ----------
import json, uuid, datetime as dt
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("common_catalog", "")
dbutils.widgets.text("common_schema", "fp_common")
dbutils.widgets.text("grants_enforced", "false")
enforced = dbutils.widgets.get("grants_enforced") == "true"
cat, sch = dbutils.widgets.get("common_catalog"), dbutils.widgets.get("common_schema")
fq = lambda t: f"`{cat}`.`{sch}`.`{t}`"
w = WorkspaceClient()
run_id, now = str(uuid.uuid4()), dt.datetime.utcnow()
clients = [r.asDict() for r in spark.table(fq("client_registry")).where("status = 'ACTIVE'").collect()]
REQUIRED = ["silver_gl_entries", "silver_ap_invoices", "gold_pnl_monthly", "gold_ap_aging", "gold_kpi_monthly"]
GOLD = ["gold_pnl_monthly", "gold_ap_aging", "gold_kpi_monthly"]
results, runlog = [], []
add = lambda c, n, ok, d="": results.append((run_id, now, c, n, bool(ok), str(d)[:1000]))

# COMMAND ----------
def tables_of(c):
    rows = spark.sql(f"SHOW TABLES IN `{c['catalog_name']}`.`{c['schema_name']}`").collect()
    return {r.tableName for r in rows}

def shape(c, t):
    return [(f.name, f.dataType.simpleString()) for f in spark.table(f"`{c['catalog_name']}`.`{c['schema_name']}`.`{t}`").schema]

reference = {}
for c in clients:
    cid = c["client_id"]
    try:
        have = tables_of(c)
    except Exception as e:  # schema missing
        add(cid, "artefacts", False, e); continue
    missing = [t for t in REQUIRED if t not in have]
    add(cid, "artefacts", not missing, f"missing={missing}")
    if missing:
        continue
    # 2 · same shape
    for t in GOLD:
        s = shape(c, t)
        reference.setdefault(t, (cid, s))
        ref_cid, ref = reference[t]
        add(cid, f"shape:{t}", s == ref, "" if s == ref else f"differs from {ref_cid}: {set(s) ^ set(ref)}")
    # 3 · containment
    for t in REQUIRED:
        n = spark.sql(f"SELECT count(*) n FROM `{c['catalog_name']}`.`{c['schema_name']}`.`{t}` "
                      f"WHERE client_id <> '{cid}' OR client_id IS NULL").first().n
        add(cid, f"containment:{t}", n == 0, f"foreign_rows={n}")

# COMMAND ----------
# 4 · grants: a client's group must hold nothing on another client's schema
schemas = {(c["catalog_name"], c["schema_name"]): c["client_id"] for c in clients}
for c in clients:
    groups = [g for g in (c.get("group_name"), c.get("b2b_group")) if g]  # B2B guests (CIO zone)
    if not enforced or not groups:
        # dev / FEVM mock: client groups are not provisioned and apply_client_grants=false
        add(c["client_id"], "grants", not enforced, "grants not enforced in this target"); continue
    for g in groups:
        leaks, own = [], []
        try:
            for (ct, sc), owner in schemas.items():
                rows = spark.sql(f"SHOW GRANTS `{g}` ON SCHEMA `{ct}`.`{sc}`").collect()
                (own if owner == c["client_id"] else leaks).extend(f"{ct}.{sc}:{r.ActionType}" for r in rows)
        except Exception as e:  # e.g. PRINCIPAL_DOES_NOT_EXIST: group not synced from the IdP
            add(c["client_id"], f"grants:{g}", False, f"group check failed: {e}"[:500]); continue
        add(c["client_id"], f"grants:{g}", not leaks and bool(own), f"own={len(own)} foreign={leaks}")

# COMMAND ----------
# 5 · Genie scope + pipeline run log
for c in clients:
    cid = c["client_id"]
    if c.get("genie_space_id"):
        sp = w.api_client.do("GET", f"/api/2.0/genie/spaces/{c['genie_space_id']}",
                             query={"include_serialized_space": "true"})
        ids = [t["identifier"] for t in json.loads(sp["serialized_space"])["data_sources"]["tables"]]
        own = f"{c['catalog_name']}.{c['schema_name']}."
        foreign = [i for i in ids if not i.startswith(own)]
        add(cid, "genie_scope", not foreign, f"foreign_tables={foreign}")
    p = w.pipelines.get(c["pipeline_id"])
    for u in (p.latest_updates or [])[:1]:
        runlog.append((run_id, now, cid, c["pipeline_id"], u.update_id, str(u.state.value if u.state else ""),
                       dt.datetime.fromisoformat(u.creation_time.replace("Z", "+00:00")) if u.creation_time else None, ""))

# COMMAND ----------
spark.createDataFrame(results, "run_id string, checked_at timestamp, client_id string, check_name string, passed boolean, detail string") \
     .write.mode("append").saveAsTable(f"{cat}.{sch}.isolation_check_results")
if runlog:
    spark.createDataFrame(runlog, "run_id string, logged_at timestamp, client_id string, pipeline_id string, update_id string, state string, started_at timestamp, cause string") \
         .write.mode("append").saveAsTable(f"{cat}.{sch}.pipeline_run_log")
failed = [r for r in results if not r[4]]
display(spark.table(fq("isolation_check_results")).where(f"run_id = '{run_id}'").orderBy("client_id", "check_name"))
if failed:
    raise AssertionError(f"{len(failed)} isolation/shape checks failed: {[(f[2], f[3]) for f in failed][:20]}")
print(f"all {len(results)} checks passed for {len(clients)} clients")
