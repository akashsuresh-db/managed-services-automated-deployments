# Databricks notebook source
# MAGIC %md
# MAGIC # Direct connection · Microsoft Graph (`source_type: sharepoint_list`, `ingestion: direct`)
# MAGIC Reads SharePoint list items through the Microsoft Graph API and lands each page
# MAGIC unchanged as JSON (`value`, `@odata.nextLink`), the shape bronze expects.
# MAGIC Runs as `ingest_sp`. Credentials come only from the client's secret scope: the Entra
# MAGIC app registration's `client_id` and `client_secret` (application permission Sites.Selected).
# MAGIC
# MAGIC `clients.yml` → `direct:` keys: `tenant_id`, `site_id`, `lists {entity: list_id}`.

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

tok = requests.post(f"https://login.microsoftonline.com/{src['tenant_id']}/oauth2/v2.0/token", timeout=60, data={
    "grant_type": "client_credentials", "client_id": secret("client_id"),
    "client_secret": secret("client_secret"), "scope": "https://graph.microsoft.com/.default"})
tok.raise_for_status()
headers = {"Authorization": f"Bearer {tok.json()['access_token']}"}

# COMMAND ----------
run_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")
for entity in a["entities"].split(","):
    url = (f"https://graph.microsoft.com/v1.0/sites/{src['site_id']}/lists/{src['lists'][entity]}"
           f"/items?expand=fields&$top={src.get('page_size', 200)}")
    page = 1
    while url:
        r = requests.get(url, headers=headers, timeout=60)
        r.raise_for_status()
        body = r.json()
        dbutils.fs.put(f"{a['landing_path']}/{a['source_type']}/{entity}/page_{run_ts}_{page:05d}.json",  # noqa: F821
                       json.dumps(body), True)
        url, page = body.get("@odata.nextLink"), page + 1
    print(f"{a['client_id']} {entity}: {page - 1} pages")
