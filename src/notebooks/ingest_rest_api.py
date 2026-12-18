# Databricks notebook source
# MAGIC %md
# MAGIC # REST API pull (production ingestion pattern for `source_type: rest_api`)
# MAGIC Pages through the client API with credentials from the client's own secret scope
# MAGIC (`fp_<client_id>`) and lands each page unchanged as JSON in the landing volume.
# MAGIC Bronze (`bronze/rest_api.py`) then explodes the `data` array. Watermark = last `updatedAt`.

# COMMAND ----------
import json, datetime, requests

for p in ["client_id", "landing_path", "entities", "secret_scope", "base_url"]:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in ["client_id", "landing_path", "entities", "secret_scope", "base_url"]}
token = dbutils.secrets.get(a["secret_scope"], "api_token")
ENDPOINTS = {"gl_entries": "/v1/journal-lines", "ap_invoices": "/v1/payables/invoices"}

# COMMAND ----------
run_ts = datetime.datetime.utcnow().strftime("%Y%m%dT%H%M%S")
for entity in a["entities"].split(","):
    url, page = f"{a['base_url']}{ENDPOINTS[entity]}?updatedSince=-P2D&pageSize=500", 1
    while url:
        r = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=60)
        r.raise_for_status()
        body = r.json()
        dbutils.fs.put(f"{a['landing_path']}/rest_api/{entity}/page_{run_ts}_{page:05d}.json",
                       json.dumps({"page": page, "next": body.get("next"), "data": body["data"]}), True)
        url, page = body.get("next"), page + 1
    print(f"{a['client_id']} {entity}: {page - 1} pages")
