#!/usr/bin/env python3
"""
Onboard a client in one command: appends it to config/clients.yml (release: dev, so it is
built and tested in dev first) and creates its mapping file from an existing client with
the same source type (or a contract skeleton).

  python scripts/add_client.py --name "Adventure Works" --source-type sql_server \
      [--zones azure_cio] [--like contoso_manufacturing] [--currency EUR] \
      [--entities gl_entries,ap_invoices]

Then edit config/mappings/<catalog>.yml for the client's column names and open a PR.
Promote to prod later by deleting the client's `release: dev` line.
"""
import argparse
import re
import shutil
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src" / "pipelines"))
from fp_lib.contract_spec import CONTRACT_SPEC  # noqa: E402
from resources.generator import load_clients, load_environments, slug  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--name", required=True)
ap.add_argument("--source-type", required=True)
ap.add_argument("--zones", help="comma list, default = project.zones")
ap.add_argument("--like", help="copy mapping from this client (catalog name)")
ap.add_argument("--currency")
ap.add_argument("--entities")
a = ap.parse_args()

key = slug(a.name)
clients = load_clients()
if any(c["key"] == key for c in clients):
    sys.exit(f"{key} already exists")
if a.source_type not in yaml.safe_load((ROOT / "config/source_types.yml").read_text()):
    sys.exit(f"unknown source type {a.source_type}; add it to config/source_types.yml first")
zones = [z for z in (a.zones or "").split(",") if z]
unknown = set(zones) - set(load_environments()["zones"])
if unknown:
    sys.exit(f"unknown zone(s) {sorted(unknown)}")

mapping = ROOT / f"config/mappings/{key}.yml"
like = a.like or next((c["key"] for c in clients if c["source_type"] == a.source_type), None)
if like and (ROOT / f"config/mappings/{like}.yml").exists():
    shutil.copy(ROOT / f"config/mappings/{like}.yml", mapping)
else:
    mapping.write_text(yaml.safe_dump({e: {"columns": {n: "<source expression>" for n, _, _ in cols}}
                                       for e, cols in CONTRACT_SPEC.items()}, sort_keys=False))

entry = [f"\n  - name: {a.name}", f"    source_type: {a.source_type}", f"    mapping: {key}.yml",
         "    release: dev                 # onboarding: dev only until UAT passes"]
if zones:
    entry.append(f"    zones: [{', '.join(zones)}]")
if a.currency:
    entry.append(f"    currency: {a.currency}")
if a.entities:
    entry.append(f"    entities: [{a.entities}]")
# Insert at the end of the `clients:` list, i.e. before the decommission section (or EOF).
path = ROOT / "config/clients.yml"
text = path.read_text()
m = re.search(r"\n(# ─+\n# DECOMMISSION|decommission:)", text)
cut = m.start() if m else len(text)
head = text[:cut].rstrip("\n") + "\n"
path.write_text(head + "\n".join(entry) + "\n" + text[cut:])
print(f"added {a.name} -> catalog {key} ({a.source_type}); mapping copied from {like or 'skeleton'}")
