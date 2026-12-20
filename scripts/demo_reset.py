#!/usr/bin/env python3
"""
Return the two mock workspaces to the demo baseline (git tag `demo-baseline`).

  python scripts/demo_reset.py            # restore config, then reconcile every mock zone/env
  python scripts/demo_reset.py --check    # only report which zone/env differs from the baseline

Steps
  1. Restore config/ from the tag and delete untracked files under config/ (for example a
     mapping created by add_client.py during the demo).
  2. For each mock zone/env (azure_tfo, azure_cio x dev, prod), in parallel: plan; when anything differs,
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

    def reconcile(cloud: str, tenant: str, env: str) -> str:
        where = f"{cloud}/{tenant}/{env}"
        diff = plan(cloud, tenant, env, "--var", "protect_data=false")
        if diff.strip() == "no changes":
            return f"{where}: at baseline"
        report = f"{where}: differs\n  " + diff.replace("\n", "\n  ")
        if a.check:
            return report
        log = Path(f"/tmp/demo_reset_{cloud}_{tenant}_{env}.log")
        with log.open("w") as f:
            res = subprocess.run([PY, "scripts/deploy.py", "--cloud", cloud, "--tenant", tenant,
                                  "--env", env, "--mock", "--action", "full",
                                  "--var", "protect_data=false"], cwd=ROOT, text=True,
                                 stdout=f, stderr=subprocess.STDOUT)
        if res.returncode:
            return f"{report}\n{where}: DEPLOY FAILED, see {log}"
        after = plan(cloud, tenant, env)
        if after.strip() != "no changes":
            return f"{report}\n{where}: STILL DIFFERS after reset\n{after}"
        return f"{report}\n{where}: reset to baseline (log {log})"

    # Every zone/env is its own bundle target, so they reconcile in parallel.
    from concurrent.futures import ThreadPoolExecutor
    pairs = [(c, t, e) for c, t in ZONES for e in ENVS]
    with ThreadPoolExecutor(len(pairs)) as pool:
        results = list(pool.map(lambda p: reconcile(*p), pairs))
    print("\n".join(results))
    if any("FAILED" in r or "STILL DIFFERS" in r for r in results):
        sys.exit(1)

if __name__ == "__main__":
    main()
