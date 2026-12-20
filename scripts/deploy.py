#!/usr/bin/env python3
"""
One entry point for every Finance Pulse deployment: cloud × tenant × env.

  python scripts/deploy.py --cloud gcp   --tenant tfo --env dev  [--mock] [--action full]
  python scripts/deploy.py --cloud azure --tenant cio --env prod --action plan

Actions
  validate   bundle validate --strict
  plan       per-client summary of what the next deploy creates / updates / deletes
  deploy     bundle deploy
  run        run the orchestrator (register -> ingest -> build every client -> checks)
  full       deploy -> run -> deploy (adds Genie for newly built clients) -> run
  client     rebuild ONE client's medallion pipeline (--client <catalog name>)
  summary    bundle summary
  destroy    MOCK ONLY: remove everything this zone/env deployed, data included

Auth
  --mock     uses the FEVM profile from config/environments.yml (mock block)
  otherwise  uses --profile, or DATABRICKS_HOST + OAuth M2M env vars (CI service principal).
             The generator refuses to deploy into any workspace other than the zone/env host.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
ENVS = yaml.safe_load((ROOT / "config/environments.yml").read_text())


def zone_for(cloud: str, tenant: str) -> str:
    hits = [z for z, v in ENVS["zones"].items() if v["cloud"] == cloud and v["tenant"] == tenant]
    if not hits:
        valid = sorted((v["cloud"], v["tenant"]) for v in ENVS["zones"].values())
        sys.exit(f"no landing zone for cloud={cloud} tenant={tenant}; valid: {valid}")
    return hits[0]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cloud", required=True, choices=sorted({v["cloud"] for v in ENVS["zones"].values()}))
    ap.add_argument("--tenant", required=True, choices=sorted({v["tenant"] for v in ENVS["zones"].values()}))
    ap.add_argument("--env", required=True, choices=["dev", "prod"])
    ap.add_argument("--mock", action="store_true", help="deploy onto the FEVM test workspaces")
    ap.add_argument("--action", default="plan",
                    choices=["validate", "plan", "deploy", "run", "full", "client", "summary", "destroy"])
    ap.add_argument("--client", help="client catalog name for --action client")
    ap.add_argument("--profile", help="CLI profile (non-mock)")
    ap.add_argument("--var", action="append", default=[], help="extra bundle var, e.g. protect_data=false")
    a = ap.parse_args()

    if a.action == "destroy":
        if not a.mock:
            sys.exit("destroy is limited to --mock; real zones delete client data only via decommission")
        a.var.append("protect_data=false")   # lift prevent_destroy and retention on the mock
    zone = zone_for(a.cloud, a.tenant)
    target = f"{zone}_{a.env}"
    common = ["-t", target]
    variables = list(a.var)
    if a.mock:
        m = ENVS["mock"]["envs"][a.env]
        common += ["--profile", m["profile"]]
        # FEVM has no client groups or real sources and must stay cheap.
        variables = ["mock=true", "simulate_sources=true", "apply_client_grants=false",
                     "pause_schedule=PAUSED", *variables]
    elif a.profile:
        common += ["--profile", a.profile]
    var_args = [f"--var={v}" for v in variables]
    print(f"» zone={zone} cloud={a.cloud} tenant={a.tenant} env={a.env} target={target}"
          f"{' MOCK' if a.mock else ''} vars={variables}", flush=True)

    def cli(*args: str, capture: bool = False) -> str:
        cmd = ["databricks", "bundle", *args, *common, *var_args]
        print("$", " ".join(cmd), flush=True)
        res = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=capture)
        if res.returncode:
            if capture:
                sys.stderr.write(res.stdout + res.stderr)
            sys.exit(res.returncode)
        return res.stdout if capture else ""

    if a.action == "validate":
        cli("validate", "--strict")
    elif a.action == "summary":
        cli("summary")
    elif a.action == "plan":
        print_plan(json.loads(cli("plan", "-o", "json", capture=True)))
    elif a.action == "deploy":
        cli("deploy", "--auto-approve")
    elif a.action == "run":
        cli("run", "fp_orchestrator")
    elif a.action == "full":
        cli("deploy", "--auto-approve")
        cli("run", "fp_orchestrator")
        cli("deploy", "--auto-approve")     # Genie spaces for clients whose gold now exists
        cli("run", "fp_orchestrator")       # register Genie IDs, re-check isolation
    elif a.action == "destroy":
        cli("destroy", "--auto-approve")
    elif a.action == "client":
        if not a.client:
            sys.exit("--client <catalog name> is required")
        cli("run", f"cl_{a.client}_medallion")


def print_plan(plan: dict) -> None:
    """Group bundle plan entries by client: 'contoso_manufacturing: create 5 (...)'."""
    import re
    suffix = re.compile(r"_(medallion|genie|dashboard|landing|lfc_gateway|lfc_ingest)$")
    by: dict[str, dict[str, list[str]]] = {}
    for rkey, change in plan.get("plan", {}).items():
        action = change.get("action", "?")
        if action in ("skip", ""):
            continue
        name = rkey.split(".", 2)[-1]
        who = suffix.sub("", name[3:]) if name.startswith("cl_") else "platform"
        label = rkey.split(".", 1)[1]
        # Shared jobs (shards, orchestrator): name the client tasks that actually change.
        tasks = sorted({m.group(1) for f, ch in (change.get("changes") or {}).items()
                        if ch.get("action") not in ("skip", None)
                        for m in [re.match(r"tasks\[task_key='([^']+)'\]", f)] if m})
        if action == "update" and tasks:
            label += f"[{', '.join(tasks)}]"
        by.setdefault(who, {}).setdefault(action, []).append(label)
    if not by:
        print("no changes")
    for who in sorted(by):
        print(f"{who}: " + "; ".join(f"{act} {len(v)} ({', '.join(sorted(v))})" for act, v in sorted(by[who].items())))


if __name__ == "__main__":
    main()
