# Databricks notebook source
# MAGIC %md
# MAGIC # Direct connection · SFTP (`source_type: sftp_csv`, `ingestion: direct`)
# MAGIC For sources without a Lakeflow Connect SFTP connection or a storage sync: copies new
# MAGIC files from the client's SFTP server into the landing volume, where Auto Loader reads
# MAGIC them. Files already landed are skipped. Runs as `ingest_sp`. Credentials come only
# MAGIC from the client's secret scope: `username` and `password` or `private_key`.
# MAGIC
# MAGIC `clients.yml` → `direct:` keys: `host`, `port` (default 22), `paths {entity: remote_dir}`,
# MAGIC `pattern` (default `*.csv`).

# COMMAND ----------
# MAGIC %pip install paramiko==3.5.1

# COMMAND ----------
import fnmatch
import io
import json
import os

import paramiko

PARAMS = ["client_id", "source_type", "landing_path", "entities", "secret_scope", "source"]
for p in PARAMS:
    dbutils.widgets.text(p, "")  # noqa: F821
a = {p: dbutils.widgets.get(p) for p in PARAMS}  # noqa: F821
src = json.loads(a["source"] or "{}")
secret = lambda k: dbutils.secrets.get(a["secret_scope"], k)  # noqa: E731,F821


def credentials() -> dict:
    try:
        return {"pkey": paramiko.RSAKey.from_private_key(io.StringIO(secret("private_key")))}
    except Exception:
        return {"password": secret("password")}


# COMMAND ----------
transport = paramiko.Transport((src["host"], int(src.get("port", 22))))
transport.connect(username=secret("username"), **credentials())
sftp = paramiko.SFTPClient.from_transport(transport)
try:
    for entity in a["entities"].split(","):
        target = f"{a['landing_path']}/{a['source_type']}/{entity}"
        os.makedirs(target, exist_ok=True)
        landed = set(os.listdir(target))
        new = [f for f in sftp.listdir(src["paths"][entity])
               if fnmatch.fnmatch(f, src.get("pattern", "*.csv")) and f not in landed]
        for f in new:
            sftp.get(f"{src['paths'][entity]}/{f}", f"{target}/{f}")
        print(f"{a['client_id']} {entity}: {len(new)} new files")
finally:
    sftp.close()
    transport.close()
