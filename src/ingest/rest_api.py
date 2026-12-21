# Databricks notebook source
# MAGIC %md
# MAGIC # Direct connection · REST API (`source_type: rest_api`, `ingestion: direct`)
# MAGIC Pages through the client's API and lands each page unchanged as JSON in the landing
# MAGIC volume; bronze (`src/pipelines/bronze/rest_api.py`) then explodes the `data` array.
# MAGIC Runs as `ingest_sp`. Credentials come only from the client's secret scope:
# MAGIC `api_token` (bearer) or `client_id` + `client_secret` (OAuth client credentials).
# MAGIC
# MAGIC `clients.yml` → `direct:` keys: `base_url`, `endpoints {entity: path}`, `auth`
# MAGIC (`bearer` | `oauth_client_credentials`), `token_url`, `page_size`, `lookback`.

# COMMAND ----------
import datetime
import json

import requests

PARAMS = ["client_id", "source_type", "landing_path", "entities", "secret_scope", "source"]
for p in PARAMS:
    dbutils.widgets.text(p, "")  # noqa: F821
a = {p: dbutils.widgets.get(p) for p in PARAMS}  # noqa: F821
src = json.loads(a["source"] or "{}")
secret = lambda k: dbutils.secrets.get(a["secret_scope"], k)  # noqa: E731,F821

ENDPOINTS = {"gl_entries": "/v1/journal-lines", "ap_invoices": "/v1/payables/invoices", **src.get("endpoints", {})}


def token() -> str:
    if src.get("auth", "bearer") == "oauth_client_credentials":
        r = requests.post(src["token_url"], timeout=60, data={
            "grant_type": "client_credentials", "client_id": secret("client_id"),
            "client_secret": secret("client_secret"), **({"scope": src["scope"]} if src.get("scope") else {})})
        r.raise_for_status()
        return r.json()["access_token"]
    return secret("api_token")


# COMMAND ----------
headers = {"Authorization": f"Bearer {token()}"}
run_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")
for entity in a["entities"].split(","):
    url = (f"{src['base_url']}{ENDPOINTS[entity]}"
           f"?updatedSince={src.get('lookback', '-P2D')}&pageSize={src.get('page_size', 500)}")
    page = 1
    while url:
        r = requests.get(url, headers=headers, timeout=60)
        r.raise_for_status()
        body = r.json()
        dbutils.fs.put(f"{a['landing_path']}/{a['source_type']}/{entity}/page_{run_ts}_{page:05d}.json",  # noqa: F821
                       json.dumps({"page": page, "next": body.get("next"), "data": body["data"]}), True)
        url, page = body.get("next"), page + 1
    print(f"{a['client_id']} {entity}: {page - 1} pages")
