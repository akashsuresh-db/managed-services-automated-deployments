# Databricks notebook source
# MAGIC %md
# MAGIC # Release one client (run as release_sp · after every build)
# MAGIC 1. **Gold metric views** — `CREATE OR REPLACE VIEW ... WITH METRICS` from the shared
# MAGIC    definition plus the client's overrides (rendered by the bundle from
# MAGIC    `src/metric_views/*.yml` and `config/clients.yml`).
# MAGIC 2. **Column tag, then release tag** — for every table declared in `config/release.yml`:
# MAGIC    `client_scope = client_id` on the one client column, then `release_status`.
# MAGIC 3. **Recheck** — a released client table must have exactly one column tagged
# MAGIC    client_scope. If not, its release tag is removed (the table closes again under
# MAGIC    Policy A) and the task fails, which alerts the platform team.
# MAGIC
# MAGIC Tables the pipeline created but the manifest does not declare stay closed and are
# MAGIC reported. Tags are re-applied on every run because pipeline refreshes re-run the
# MAGIC dataset definitions.

# COMMAND ----------
import json
P = ["client_id", "catalog", "schema", "client_column", "tables", "metric_views"]
for p in P:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in P}
cat, sch, col = a["catalog"], a["schema"], a["client_column"]
manifest, views = json.loads(a["tables"]), json.loads(a["metric_views"])
fq = lambda t: f"`{cat}`.`{sch}`.`{t}`"  # noqa: E731
KIND = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE",
        "VIEW": "VIEW", "METRIC_VIEW": "VIEW"}

def objects():
    return {r.table_name: r.table_type for r in spark.sql(
        f"SELECT table_name, table_type FROM `{cat}`.information_schema.tables WHERE table_schema = '{sch}'").collect()}

def client_columns(t):
    return [r.column_name for r in spark.sql(
        f"SELECT column_name FROM `{cat}`.information_schema.column_tags WHERE schema_name = '{sch}' "
        f"AND table_name = '{t}' AND tag_name = 'client_scope' AND tag_value = 'client_id'").collect()]

# COMMAND ----------
# 1 · Gold metric views (CREATE OR REPLACE clears tags; step 2 re-applies them).
have = objects()
for name, body in views.items():
    spark.sql(f"CREATE OR REPLACE VIEW {fq(name)} WITH METRICS LANGUAGE YAML AS $$\n{body}\n$$")
    spark.sql(f"ALTER VIEW {fq(name)} SET TAGS ('release_status' = 'open')")
    print(f"published metric view {name}")

# COMMAND ----------
# 2 · Column tag, then release tag.
have, problems, released = objects(), [], []
for t, spec in manifest.items():
    if t not in have or spec["release"] == "closed":
        continue
    kind = KIND.get(have[t], "TABLE")
    if spec["release"] == "client_rls":
        spark.sql(f"ALTER {kind} {fq(t)} ALTER COLUMN `{spec['client_column']}` SET TAGS ('client_scope' = 'client_id')")
    spark.sql(f"ALTER {kind} {fq(t)} SET TAGS ('release_status' = '{spec['release']}')")
    released.append(t)
undeclared = sorted(set(have) - set(manifest) - set(views))
if undeclared:
    problems.append(f"not declared in config/release.yml, left closed: {undeclared}")

# COMMAND ----------
# 3 · Recheck: exactly one tagged client column per released client table.
for t in released:
    if manifest[t]["release"] != "client_rls":
        continue
    cols = client_columns(t)
    if cols != [manifest[t]["client_column"]]:
        spark.sql(f"ALTER {KIND.get(have[t], 'TABLE')} {fq(t)} UNSET TAGS ('release_status')")
        problems.append(f"{t}: client_scope columns {cols}, expected [{manifest[t]['client_column']}]; release removed")

print(f"{a['client_id']}: released {released} + metric views {sorted(views)}")
if [p for p in problems if "release removed" in p]:
    raise AssertionError(f"{a['client_id']}: {problems}")
for p in problems:
    print("WARNING", p)
