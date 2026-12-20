# Demo runbook · dev → prod propagation on two workspaces

The demo shows one bundle releasing a multi-client solution from a dev workspace to a
prod workspace. Every lifecycle event is a one-file change to `config/clients.yml`,
followed by a plan and a deploy.

| Role | Workspace | CLI profile | Where clients appear |
|---|---|---|---|
| Dev | `fevm-akash-fevm-ts` | `fevm-ts` | `akash_fevm_ts_catalog.aztfo__<client>` |
| Prod | `fevm-genie-benchmarking` | `genie-bench` | `genie_benchmarking_catalog.aztfo__<client>` |

The mock stands in for the real topology. Each client catalog becomes a schema with a
zone prefix: `aztfo__` for the Azure internal zone and `azcio__` for the Azure B2B zone.
Sources are simulated and grants are switched off. Both workspaces share one metastore.

## Baseline (git tag `demo-baseline`)

| Zone | Clients | Visible in each workspace |
|---|---|---|
| `azure_tfo` (Azure, internal) | Northwind Retail, Contoso Manufacturing, Fabrikam Logistics, Adventure Works | one schema, one pipeline, one dashboard and one Genie space per client, plus `fp_aztfo__orchestrator` |
| `azure_cio` (Azure, B2B) | Tailspin Health | the same, with `azcio__` names and `fp_azcio__orchestrator` |

Run the commands from the repository root with `.venv/bin/python` (written `py` below).

## Before the session (about 30 minutes ahead)

1. Check both logins: `databricks current-user me -p fevm-ts` and `-p genie-bench`.
2. Run `py scripts/demo_reset.py --check`. Every zone/env must report `at baseline`. If
   not, run `py scripts/demo_reset.py` (about 10 minutes; zone/envs reset in parallel).
3. Open these tabs:
   - `config/clients.yml` in the editor
   - Catalog Explorer, Jobs and Genie in both workspaces
4. Optional pre-stage: run act 2 (`add_client.py` and the dev `full` deploy) beforehand and
   keep the edit. In the session, show the diff, Litware in the dev workspace and the prod
   plan (`no changes`), then continue live from act 3.

## Story and talk track

| Act | Run | Show and say |
|---|---|---|
| 1 · One bundle, two workspaces (3 min) | `py scripts/deploy.py --cloud azure --tenant tfo --env prod --mock --action plan` → `no changes` | Both workspaces hold the same five clients. Dev and prod are two environments of one release. "Deploys move code and configuration, never data." Point out the per-client schema, pipeline, dashboard and Genie space. |
| 2 · Onboard in dev (5 min) | `py scripts/add_client.py --name "Litware Bank" --source-type sql_server --currency EUR` · plan dev · plan prod · deploy dev `--action full` | The new entry carries `release: dev`. The dev plan shows `litware_bank: create 4` (schema, landing volume, pipeline, dashboard) and the prod plan shows `no changes`. After the deploy (about 10 min), `aztfo__litware_bank` and the Genie space *Finance Pulse · Litware Bank* exist in dev only. Genie is added on the second pass of `full`, once gold tables exist. |
| 3 · Promote to prod (5 min) | delete the `release: dev` line · plan prod · deploy prod `--action full` | The prod plan shows the same `litware_bank: create 4`. The dev plan shows only the Litware register task (its `release` flag changes to prod). One edit promotes the client, and no other client changes. Deploy prod with `full` (about 9 min) and deploy dev with `--action deploy`. |
| 4 · Customise one client (3 min) | in `config/mappings/northwind_retail.yml` set `cost_center: upper(trim(CostCentre))` · plan dev · `--action deploy` then `--action client --client northwind_retail` (about 2 min) | The plan lists `northwind_retail: update 1` (its pipeline) and only `register_northwind_retail` inside the shared job. Prod is untouched until the next prod deploy carries the change. |
| 5 · Offboard with data protection (5 min) | delete the Fabrikam entry · plan dev and prod · `--action deploy` then `--action run` in both (about 4 min) | Dev plan: `delete 5`, everything goes. Prod plan: `delete 3` (pipeline, dashboard, Genie) and `update 2` (schema and volume are kept and marked retained). Prod also carries Northwind's act-4 change. Afterwards `gold_kpi_monthly` is still queryable in prod. |
| 6 · Approved deletion (2 min) | add `{client: fabrikam_logistics, zone: azure_tfo, env: prod, approved_by: …, ticket: …}` under `decommission:` · plan prod · deploy prod (about 30 s) | The plan now shows `fabrikam_logistics: delete 2` (schema and volume). Data is deleted only with a named approval, scoped to one zone/env. The entry stays as the audit record. |
| 7 · Portability (3 min) | plan only: `--cloud gcp --tenant tfo --env dev --mock --action plan` after setting `project.zones: [gcp_tfo]`; `zones: [azure_cio]` on one client for a client-level move | Project: the GCP plan creates every client plus the platform, using the same files. Client: with `zones: [azure_tfo, azure_cio]` on Contoso, the B2B-zone plan shows `contoso_manufacturing: create 4`. Removing `azure_tfo` completes the cut-over. Tailspin Health is the completed example. Undo only these edits before continuing. |
| 8 · Real release path (2 min) | `.github/workflows/finance-pulse.yml` | A PR runs the tests and posts a plan for every zone/env. Merging deploys dev, and a release deploys prod with per-zone approvals. The live demo ran the same commands by hand. |

## After the session

`py scripts/demo_reset.py` restores `config/` from the tag and deletes untracked mapping
files. It then redeploys every zone/env that differs, with protection lifted (mock only).
Litware Bank is removed, Fabrikam Logistics is rebuilt, and Northwind's mapping is
reverted. The script ends with a protected plan that must report `no changes`.

## Timings measured in the rehearsal

| Step | Duration |
|---|---|
| plan (any zone/env) | ~20 s |
| `--action full` adding one client | 9–10 min |
| deploy + run (offboarding, no new builds) | 4 min |
| client rebuild (`--action client`) | 2 min |
| `demo_reset.py` after the full story | 20 min measured (sequential); expected ~10 min now that zone/envs reset in parallel |
