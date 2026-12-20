#!/usr/bin/env python3
"""
Return the two mock workspaces to the demo baseline (git tag `demo-baseline`).

  python scripts/demo_reset.py            # restore config, then reconcile every mock zone/env
  python scripts/demo_reset.py --check    # only report which zone/env differs from the baseline

Steps
  1. Restore config/ from the tag and delete untracked files under config/ (for example a
     mapping created by add_client.py during the demo).
  2. For each mock zone/env (azure_tfo, azure_cio x dev, prod): plan; when anything differs,
     run `deploy.py --action full` with protect_data=false so clients added during the demo
     are removed and clients offboarded during the demo are rebuilt.
  3. Plan again in normal (protected) mode and require "no changes".

Mock only. Real zones never run with protect_data=false.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
TAG = "demo-baseline"
ZONES = [("azure", "tfo"), ("azure", "cio")]   # zones placed in the baseline
ENVS = ["dev", "prod"]


def sh(*cmd: str, capture: bool = True) -> str:
    res = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=capture)
    if res.returncode:
        sys.exit(f"failed: {' '.join(cmd)}\n{(res.stdout or '') + (res.stderr or '')}")
    return res.stdout or ""


def plan(cloud: str, tenant: str, env: str, *extra: str) -> str:
    out = sh(PY, "scripts/deploy.py", "--cloud", cloud, "--tenant", tenant, "--env", env,
             "--mock", "--action", "plan", *extra)
    return "\n".join(l for l in out.splitlines() if not l.startswith(("»", "$")))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="report drift only")
    a = ap.parse_args()

    if not a.check:
        sh("git", "rev-parse", "--verify", f"refs/tags/{TAG}")
        sh("git", "checkout", TAG, "--", "config")
        removed = sh("git", "clean", "-f", "--", "config").strip()
        print(f"config/ restored from {TAG}" + (f"\n{removed}" if removed else ""))

    for cloud, tenant in ZONES:
        for env in ENVS:
            where = f"{cloud}/{tenant}/{env}"
            diff = plan(cloud, tenant, env, "--var", "protect_data=false")
            if diff.strip() == "no changes":
                print(f"{where}: at baseline")
                continue
            print(f"{where}: differs\n  " + diff.replace("\n", "\n  "))
            if a.check:
                continue
            sh(PY, "scripts/deploy.py", "--cloud", cloud, "--tenant", tenant, "--env", env,
               "--mock", "--action", "full", "--var", "protect_data=false", capture=False)
            after = plan(cloud, tenant, env)
            if after.strip() != "no changes":
                sys.exit(f"{where}: still differs after reset\n{after}")
            print(f"{where}: reset to baseline")


if __name__ == "__main__":
    main()
