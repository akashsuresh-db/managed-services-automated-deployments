# Finance Pulse · Model B · portable Declarative Automation Bundle

One bundle deploys the Finance Pulse solution (code, pipelines, jobs, Genie spaces,
dashboards, grants) to any of three landing zones, in dev or prod. Data never moves with a
deploy; every zone/env has its own account or metastore and storage.

| Zone | Cloud · tenant | Use | Metastores |
|---|---|---|---|
| `gcp_tfo` | GCP · TFO EU | must be GCP, or no cloud preference | one account, dev and prod metastores in different regions |
| `azure_tfo` | Azure · TFO EU tenant | internal projects, no B2B access | `metastore_topology` (separate by default; confirm) |
| `azure_cio` | Azure · CIO EU tenant | client mandates Entra B2B access | separate; B2B guest group granted alongside the client group |

## Inputs

```bash
python scripts/deploy.py --cloud gcp|azure --tenant tfo|cio --env dev|prod [--mock] \
    --action validate|plan|deploy|run|full|client|summary|destroy [--client <catalog>]
```

`cloud × tenant` selects the zone, and `env` selects dev or prod. Together they pick one of
six targets (`gcp_tfo_dev` … `azure_cio_prod`). Targets hold no host. Each target's host,
account, metastore, region, warehouse, storage root, CI principal and group templates live
in `config/environments.yml`. The generator refuses to deploy a target into any other
workspace, and refuses a zone whose entries are still `<placeholders>`.

## Naming

- Client catalog = client name (`contoso_manufacturing`), schema `finance`, with no env
  prefix or suffix. Dev and prod are separate metastores. If a zone's dev and prod share one
  metastore, set `metastore_topology: shared` and dev catalogs get `_dev`.
- Platform catalog `finance_pulse_platform.control` holds the client registry (with zone,
  cloud, tenant, env), the run log, isolation results and benchmarks.
- Storage: `storage_root` per zone/env (`gs://…/{client}`, `abfss://…/{client}`).

## Control file: `config/clients.yml`

| Change | Edit | Effect |
|---|---|---|
| Onboard | `scripts/add_client.py --name … --source-type …` (adds `release: dev`) | built in dev only; prod after the line is removed |
| Customise | client mapping file, `conform`, `genie_instructions`, `entities` | only that client's resources change |
| Move one client to another cloud | `zones: [azure_cio]` (list both during cut-over) | created in the new zone, removed from the old |
| Move or replicate the project | `project.zones` | every client without its own `zones` follows |
| Pause | `enabled: false` | catalog, schema and volume kept; pipeline, dashboard, Genie and lane removed |
| Offboard | delete the entry | dev: everything destroyed. prod: compute and serving destroyed, data **retained** |
| Delete data in prod | `decommission: [{client, zone, env, approved_by, ticket}]` | catalog, schema, tables and volume destroyed in that zone/env only |

**Data protection in prod.** `lifecycle.prevent_destroy` only guards resources that are
still declared; removing a client from config would delete its data. In protected targets
the generator therefore lists the client catalogs (mock: schemas) already tagged with
`fp_zone`/`fp_env`. Any client whose data is there but no longer placed there (offboarded,
or moved to another cloud) keeps its data containers until a `decommission` approval names
that client, zone and env. If the workspace cannot be listed, the deploy fails rather than
risk deleting data. Pipeline-managed tables stay queryable after their pipeline is removed.

Placement lives in config, not on the command line. Every deploy is a complete picture of
its environment, so a partial deploy can never destroy another client.

## Layout

```
config/environments.yml   landing zones × env (+ FEVM mock map)
config/clients.yml        project zones + clients (master control file)
config/source_types.yml   ingestion pattern registry (SharePoint, SQL Server, SFTP, REST)
config/mappings/*.yml     per-client source -> canonical silver contract
resources/generator.py    emits every per-client and platform resource for the target
src/pipelines/            bronze (per source type), silver (mapping / custom), gold (common)
src/notebooks/            platform setup, register, simulate, REST ingest, isolation, benchmark
scripts/deploy.py         cloud/tenant/env entry point;  scripts/add_client.py  onboarding
scripts/demo_reset.py     return the mock workspaces to the demo baseline
docs/DEMO.md              demo runbook and talk track
tests/                    control-file tests + offline render of all six targets
.github/workflows/        PR: test + plan · main: every zone's dev · release: every zone's prod
```

## Mocks (FEVM)

`--mock` maps dev → `fevm-ts` and prod → `fevm-genie-benchmarking`. FEVM cannot create
catalogs, so each client catalog becomes a schema in the workspace catalog. The two mock
zones for Azure share the FEVM metastores with `gcp_tfo`, so their schemas carry `aztfo__`
or `azcio__`. Both FEVM workspaces share one metastore. The mock therefore proves workspace
separation and the dev → prod promotion path, but not metastore separation. The mock also
turns grants off (no client groups on FEVM) and simulates sources.

**Demo.** [`docs/DEMO.md`](docs/DEMO.md) is the runbook and talk track for the dev → prod
story (onboard, promote, customise, offboard, approved deletion, portability).
`scripts/demo_reset.py` returns both mock workspaces to the `demo-baseline` tag afterwards.
`--action destroy` is limited to `--mock`.

## Not covered by the mock

Real catalogs, storage roots and B2B grants are covered by the offline render tests only.
The same applies to Lakeflow Connect (connections are per metastore and must exist in each
zone/env) and to the CI service principals.
