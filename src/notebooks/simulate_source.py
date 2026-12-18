# Databricks notebook source
# MAGIC %md
# MAGIC # Simulated source landing (dev only, `var.simulate_sources = true`)
# MAGIC Writes each client's data into its landing volume **in the native shape of its source
# MAGIC type**, so the bronze modules and per-client mappings are exercised exactly as they
# MAGIC would be against the real system:
# MAGIC
# MAGIC | source_type | landed as | real connector |
# MAGIC |---|---|---|
# MAGIC | sharepoint_list | Graph API JSON pages (`value[].fields`) | Lakeflow Connect SharePoint / Graph API |
# MAGIC | sql_server | CDC Parquet extracts (`__op`, `__lsn`) | Lakeflow Connect SQL Server |
# MAGIC | sftp_csv | `;` CSV, `dd/MM/yyyy`, `1.234,50` | Lakeflow Connect SFTP / storage sync |
# MAGIC | rest_api | paginated JSON envelopes, nested records | `ingest_rest_api.py` |
# MAGIC
# MAGIC First run lands 12 months of history; later runs land an incremental batch
# MAGIC (new lines, re-sent updates and, for SQL Server, CDC deletes).

# COMMAND ----------
import csv, hashlib, io, json, os, random, datetime as dt
import pandas as pd
import zlib

for p in ["client_id", "source_type", "landing_path", "entities", "currency"]:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in ["client_id", "source_type", "landing_path", "entities", "currency"]}
cid, st, cur = a["client_id"], a["source_type"], a["currency"]
entities = a["entities"].split(",")
base = f"{a['landing_path']}/{st}"
today = dt.date.today()
batch = dt.datetime.utcnow().strftime("%Y%m%d%H%M%S")

def is_first_run(entity):
    p = f"{base}/{entity}"
    return not os.path.exists(p) or not [f for f in os.listdir(p) if not f.startswith((".", "_"))]

# COMMAND ----------
# Canonical synthetic facts (same generator for every client, scaled per client).
rng = random.Random(f"{cid}-{batch}")
scale = 1 + (zlib.crc32(cid.encode()) % 5)   # stable per client
ACCOUNTS = [("4000", "REVENUE", 60000), ("4100", "REVENUE", 15000), ("5000", "COGS", 30000),
            ("5100", "COGS", 6000), ("6000", "OPEX", 9000), ("6100", "OPEX", 4000), ("7000", "OTHER", 1200)]
CODE = "".join(w[0] for w in cid.split("_")).upper()[:4]   # northwind_retail -> NR
ENTITIES = [f"{CODE}-01", f"{CODE}-02"]
VENDORS = [(f"V{i:03d}", n) for i, n in enumerate(
    ["Acme Supplies", "Globex Freight", "Initech IT", "Umbrella Facilities", "Stark Components", "Wayne Utilities"], 1)]

def gl_facts(first):
    months = range(12, -1, -1) if first else [0]
    rows, n = [], 0
    for m in months:
        anchor = (today.replace(day=1) - dt.timedelta(days=30 * m))
        for ent in ENTITIES:
            for code, cat, avg in ACCOUNTS:
                for _ in range(3 if first else 1):
                    n += 1
                    day = anchor.replace(day=rng.randint(1, 28))
                    if day > today:
                        day = today
                    rows.append({"id": f"{cid}-JE-{batch[-6:] if not first else 'H'}{n:06d}", "date": day,
                                 "entity": ent, "account": code, "category": cat,
                                 "cc": f"CC{rng.randint(10, 14)}",
                                 "amount": round(avg * scale / 3 * rng.uniform(0.7, 1.3), 2)})
    return rows

def ap_facts(first):
    rows = []
    for i in range(240 if first else 15):
        inv = today - dt.timedelta(days=rng.randint(0, 365 if first else 5))
        due = inv + dt.timedelta(days=rng.choice([30, 45, 60]))
        paid = inv + dt.timedelta(days=rng.randint(10, 80)) if rng.random() < 0.75 else None
        if paid and paid > today:
            paid = None
        v = rng.choice(VENDORS)
        rows.append({"id": f"{cid}-INV-{batch[-6:] if not first else 'H'}{i:05d}", "vendor_id": v[0],
                     "vendor_name": v[1], "inv": inv, "due": due, "paid": paid,
                     "amount": round(rng.uniform(500, 25000) * scale, 2)})
    return rows

# COMMAND ----------
# Source-native writers
def write_text(entity, name, text):
    os.makedirs(f"{base}/{entity}", exist_ok=True)
    with open(f"{base}/{entity}/{name}", "w") as f:
        f.write(text)

def stable_int(s):
    return int(hashlib.md5(s.encode()).hexdigest()[:12], 16)

def iso(d):
    return f"{d.isoformat()}T00:00:00Z" if d else None

def eu(x):  # 1234.5 -> "1.234,50"
    return f"{x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

def sharepoint(entity, rows):
    now = dt.datetime.utcnow().isoformat() + "Z"
    if entity == "gl_entries":
        items = [{"id": str(i), "lastModifiedDateTime": now, "fields": {
            "Title": r["id"], "PostingDate": iso(r["date"]), "GLAccount": r["account"], "CostCentre": r["cc"],
            "Company": r["entity"], "Currency": cur,
            # credits stored negative in this client's list
            "AmountLC": str(-r["amount"] if r["category"] == "REVENUE" else r["amount"])}} for i, r in enumerate(rows)]
    else:
        items = [{"id": str(i), "lastModifiedDateTime": now, "fields": {
            "Title": r["id"], "VendorCode": r["vendor_id"], "VendorName": r["vendor_name"],
            "InvoiceDate": iso(r["inv"]), "DueDate": iso(r["due"]), "PaidDate": iso(r["paid"]),
            "InvoiceAmount": str(r["amount"]), "PaymentStatus": "Paid" if r["paid"] else "Open"}} for i, r in enumerate(rows)]
    for p in range(0, len(items), 200):
        write_text(entity, f"page_{batch}_{p // 200:04d}.json",
                   json.dumps({"@odata.nextLink": None, "value": items[p:p + 200]}))

def sql_server(entity, rows, first):
    lsn0 = int(batch)
    if entity == "gl_entries":
        tcode = {"REVENUE": "REV", "COGS": "COGS", "OPEX": "OPEX", "OTHER": "OTH"}
        pfx = {"REVENUE": "R-", "COGS": "C-", "OPEX": "E-", "OTHER": "O-"}
        df = pd.DataFrame([{
            "JournalLineID": stable_int(r["id"]), "CompanyCode": r["entity"],
            "PostingDt": pd.Timestamp(r["date"]), "AccountNo": pfx[r["category"]] + r["account"],
            "AccountType": tcode[r["category"]], "CostCenterID": int(r["cc"][2:]),
            "AmountTxn": r["amount"], "CurrencyCode": cur, "__op": "I", "__lsn": lsn0 * 10000 + i}
            for i, r in enumerate(rows)])
    else:
        df = pd.DataFrame([{
            "InvoiceID": stable_int(r["id"]), "SupplierID": int(r["vendor_id"][1:]),
            "SupplierName": r["vendor_name"], "InvDate": pd.Timestamp(r["inv"]), "DueDt": pd.Timestamp(r["due"]),
            "PaymentDt": pd.Timestamp(r["paid"]) if r["paid"] else pd.NaT, "GrossAmt": r["amount"],
            "InvStatus": "P" if r["paid"] else "O", "__op": "I", "__lsn": lsn0 * 10000 + i}
            for i, r in enumerate(rows)])
    if not first and len(df) > 2:  # CDC: one update and one delete in every incremental batch
        df.loc[0, "__op"], df.loc[1, "__op"] = "U", "D"
    os.makedirs(f"{base}/{entity}", exist_ok=True)
    df.to_parquet(f"{base}/{entity}/cdc_{batch}.parquet", index=False,
                  coerce_timestamps="us", allow_truncated_timestamps=True)  # Spark reads micros, not nanos

def sftp(entity, rows):
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")
    if entity == "gl_entries":
        legacy = {"4000": "L-REV-01", "4100": "L-REV-02", "5000": "L-COS-01", "5100": "L-COS-02",
                  "6000": "L-ADM-01", "6100": "L-ADM-02", "7000": "L-FIN-01"}
        w.writerow(["Voucher", "Date", "Ledger", "Dept", "Entity", "Debit", "Credit", "Ccy"])
        for r in rows:
            credit = r["category"] == "REVENUE"
            w.writerow([r["id"], r["date"].strftime("%d/%m/%Y"), legacy[r["account"]], r["cc"], r["entity"],
                        "" if credit else eu(r["amount"]), eu(r["amount"]) if credit else "", cur])
    else:
        w.writerow(["InvRef", "Supplier", "SupplierName", "InvDate", "Due", "Paid", "Value", "State"])
        for r in rows:
            w.writerow([r["id"], r["vendor_id"], r["vendor_name"], r["inv"].strftime("%d/%m/%Y"),
                        r["due"].strftime("%d/%m/%Y"), r["paid"].strftime("%d/%m/%Y") if r["paid"] else "",
                        eu(r["amount"]), "SETTLED" if r["paid"] else "OPEN"])
    write_text(entity, f"{entity}_{batch}.csv", buf.getvalue())

def rest(entity, rows):
    typ = {"REVENUE": "income", "COGS": "cost_of_sales", "OPEX": "expense", "OTHER": "other"}
    now = dt.datetime.utcnow().isoformat() + "Z"
    recs = [{"id": r["id"], "postedAt": iso(r["date"]), "updatedAt": now, "entity": r["entity"],
             "department": r["cc"], "account": {"code": r["account"], "type": typ[r["category"]]},
             "amount": {"value": str(r["amount"]), "currency": cur}} for r in rows]
    for p in range(0, len(recs), 250):
        write_text(entity, f"page_{batch}_{p // 250:04d}.json",
                   json.dumps({"page": p // 250 + 1, "next": None, "data": recs[p:p + 250]}))

# COMMAND ----------
for entity in entities:
    first = is_first_run(entity)
    rows = gl_facts(first) if entity == "gl_entries" else ap_facts(first)
    if st == "sharepoint_list":
        sharepoint(entity, rows)
    elif st == "sql_server":
        sql_server(entity, rows, first)
    elif st == "sftp_csv":
        sftp(entity, rows)
    elif st == "rest_api":
        rest(entity, rows)
    else:
        raise ValueError(f"no simulator for source_type {st}")
    print(f"{cid} {st} {entity}: {'history' if first else 'incremental'} batch, {len(rows)} rows")
