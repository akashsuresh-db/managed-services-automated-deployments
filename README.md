# Finance Pulse · Managed-Services Deployment Template

This repository is a [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) template. It deploys the Finance Pulse managed-services solution, meaning its ingestion, medallion pipelines, Genie spaces, AI/BI dashboards, jobs and access grants, to **any client, any cloud, any tenant and any environment** from one code base. Three control files describe where each client runs and what is specific to it. A Python generator turns them into every Databricks resource, and one release pipeline promotes the same artefact from development to production. Deployments carry code and configuration only. Client data never moves with a deploy.

An animated overview deck of the same storyline is in [`docs/finance-pulse-deployment-template.html`](docs/finance-pulse-deployment-template.html). Download it and open it in a browser; click or press → to step through each diagram.

---

## 1. Current state: the deployment surface

Finance Pulse is delivered by the TFO Finance & Accounting operations team as a managed service. The estate it must serve has four dimensions at once:

| Dimension | What it means for Finance Pulse |
|---|---|
| **Multi-cloud** | The service runs on GCP, Azure and AWS. Accenture operates Databricks on all three clouds, across many accounts and regions. |
| **Multi-tenant** | Deployments land in the TFO internal tenant, in the CIO tenant when a client mandates Entra B2B access, and in **client-owned** Databricks accounts when a contract requires it. |
| **Multi-client** | Each client is a separate engagement with confidential financial data. The target is **100 clients onboarded in the next three months**. |
| **Multi-environment** | Dev and prod sit in separate metastores and regions, and in some landing zones in separate Databricks accounts. Unity Catalog objects therefore cannot be shared between dev and prod. |

### Landing zones in scope

A *landing zone* is one cloud × tenant combination. Each landing zone has a dev and a prod environment, and each environment has its own workspace, metastore, storage and deploy identity.

| Zone key | Cloud · tenant | Use | Dev | Prod | Status |
|---|---|---|---|---|---|
| `gcp_tfo` | GCP · TFO EU | must run on GCP, or no cloud preference | europe-west3 (Frankfurt) | europe-west1 (Belgium) | **Confirmed.** One Databricks account, two metastores (one per region). |
| `azure_tfo` | Azure · TFO EU tenant | internal projects, no B2B access | westeurope | northeurope | **Confirmed.** Two Databricks accounts, two metastores. |
| `azure_cio` | Azure · CIO EU tenant | client mandates Entra B2B guest access | `<region>` | `<region>` | Placeholders. Not yet provisioned for Finance Pulse. |
| `aws_tfo` | AWS · TFO | projects that must run on AWS | `<eu-west-1>` | `<eu-central-1>` | Placeholders. Not yet provisioned for Finance Pulse. |
| `client_example` | client's cloud · client-owned account | contract requires the client's own environment | `<client-region>` | `<client-region>` | Template. Copy the block once per client-owned environment. |

Five landing zones × two environments give **ten deployment targets** (`gcp_tfo_dev` … `client_example_prod`). Every value lives in [`config/environments.yml`](config/environments.yml). Values in `<angle brackets>` are placeholders, and the generator refuses to deploy a zone until they are filled.

---

## 2. Paths to production

Every client deployment is roughly **50% reusable components and 50% per-client customisation**:

| Reusable (same for every client) | Per client |
|---|---|
| Ingestion pattern per source type (SharePoint, SQL Server, SFTP, REST API) | Source system and connection |
| Canonical silver contract, gold KPI models | Column mapping from the client's source to the contract |
| Genie space and dashboard design, KPI definitions | Custom transformations, Genie instructions, currency, entities |
| Orchestration, data-quality and isolation checks | Landing zone, release stage, access groups |
| CI/CD, permissions model, data protection | Contractual placement and offboarding terms |

Each deployment is a project of its own for that client. The overlap is what shortens time to production. The changes that reach production take five shapes, and **each one can target any landing zone**:

| Change type | Example |
|---|---|
| **New client** | A new client goes live in its contractual landing zone |
| **Enhancement** | A new entity, KPI or Genie instruction for one client, or for all clients |
| **Correction** | A mapping fix for one client, or a hotfix to shared code |
| **Offboarding** | The contract ends and the client's compute and serving are removed; its data is kept until deletion is approved |
| **Migration** | A client moves to another cloud, tenant or its own account for contractual reasons |

At 100 clients in three months (about eight per week), these changes overlap continuously. The template makes each of them a reviewed edit to a file, rather than a manual workspace task.

---

## 3. How the template solves it

1. **Declarative.** The bundle describes the desired state of a whole environment: every client placed there and every shared component. A deploy converges the workspace to that state, so a partial deploy can never remove another client.
2. **Parameterised.** One set of definitions is rendered per *landing zone × environment × client*. Hosts, metastores, regions, storage roots, groups and identities come from configuration, never from code.
3. **Promoted, not rebuilt.** The same commit is planned on every pull request, deployed to every zone's dev on merge, and released to every zone's prod behind an approval. Workspaces receive no manual changes.
4. **Protected by default.** In prod, client catalogs, schemas and volumes carry `lifecycle.prevent_destroy`. A client removed from configuration keeps its data until a named decommission approval exists for that zone and environment.

Best practices built in: CI/CD only, with [bundle parameterisation](https://docs.databricks.com/aws/en/dev-tools/bundles/variables) and a [catalog per client](https://docs.databricks.com/aws/en/data-governance/unity-catalog/best-practices) in [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/). It also uses [serverless](https://docs.databricks.com/aws/en/compute/serverless/) pipelines and jobs, [Lakeflow Connect](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/) for managed ingestion, one service principal per zone/env with OAuth M2M, and grants re-applied on every deploy.

---

## 4. Project structure

```
config/
  environments.yml     landing zones × env: host, account, metastore, region, warehouse,
                       storage root, CI principal, group templates, B2B
  clients.yml          MASTER CONTROL FILE: clients, placement (zones), release stage,
                       pause, offboarding, decommission approvals
  source_types.yml     ingestion pattern registry (bronze module, landing format, connector)
  mappings/<client>.yml per-client source columns -> canonical silver contract
resources/
  generator.py         emits every per-client and platform resource for the target
src/
  pipelines/bronze/    one module per source type (shared)
  pipelines/silver/    mapping-driven conform + custom/<client>_<entity>.py overrides
  pipelines/gold/      KPI models (shared)
  pipelines/fp_lib/    canonical contract, expectations, helpers
  notebooks/           platform setup, client registration, REST ingest, isolation checks,
                       cross-client benchmark, source simulation
databricks.yml         bundle, variables, ten targets <zone>_<env> (no hosts in targets)
scripts/
  deploy.py            single entry point: --cloud --tenant --env --action
  add_client.py        onboarding: appends the client (release: dev) + creates its mapping
tests/                 control-file tests + offline render of every target
.github/workflows/     PR: test + plan · main: every zone's dev · release: every zone's prod
```

```mermaid
flowchart LR
  subgraph Control files
    E[environments.yml<br/>where]
    C[clients.yml<br/>who and where]
    M[source_types.yml +<br/>mappings/]
  end
  S[src/<br/>shared code]
  G[resources/generator.py]
  E --> G
  C --> G
  M --> G
  S --> G
  G --> P1[Per client<br/>catalog · schema · landing volume<br/>Lakeflow Connect · medallion pipeline<br/>Genie space · dashboard · grants]
  G --> P2[Per zone/env platform<br/>finance_pulse_platform catalog<br/>orchestrator · build shards<br/>isolation checks · benchmark]
  P1 --> T[Target zone_env<br/>host guard · placeholder guard]
  P2 --> T
```

| Element | Role |
|---|---|
| `config/environments.yml` | The only place a workspace, account, metastore, region or storage account is named. |
| `config/clients.yml` | The only file edited to onboard, change, move, pause or offboard a client. A catalog name equals the client name, for example `contoso_manufacturing`. |
| `config/source_types.yml` | A new ingestion pattern is one bronze module plus one entry here. Clients reuse it unchanged. |
| `config/mappings/` | The per-client half of the work, expressed as Spark SQL expressions over the client's own columns. |
| `resources/generator.py` | Renders the target's complete desired state. It refuses an unconfigured zone, a host mismatch, or a deploy that would delete protected data. |
| `databricks.yml` | Targets carry the zone and environment only. Prod targets run in `mode: production` with data protection on. |

---

## 5. Mapping to the Finance Pulse architecture

| Architecture layer | Produced by the template |
|---|---|
| **Sources** (TFO data lake, internal and external databases, SharePoint, client applications, SFTP storage, email) | `source_types.yml` registers each pattern. A client's `source_type` selects one. |
| **Integration layer** (Lakeflow Connect or custom ingestion) | Per client: a Lakeflow Connect gateway and ingestion pipeline when a `connection` is configured, a REST ingest notebook task for `rest_api`, and a landing volume for file drops. |
| **Catalog per client** (bronze → silver → gold) | Per client: catalog `<client>` with schema `finance`, managed storage under the zone's `storage_root`, and one serverless medallion pipeline. Bronze uses the source-type module, silver the client mapping or custom override, gold the shared KPI models. |
| **Serving and analytics** (SQL warehouse, AI/BI dashboards, Genie space and API) | Per client: a Genie space scoped to that client's tables and a dashboard, on the zone/env SQL warehouse. |
| **Finance Pulse backend and React app** | Deployed separately. The template provides the `v_my_client` routing view (user → client catalog via group membership) that the backend uses. |
| **Logging, monitoring, alerts** | Platform catalog `finance_pulse_platform.control`: `client_registry`, `pipeline_run_log` and `isolation_check_results`. The orchestrator runs daily at 04:00 UTC and sends failure emails to `alert_emails`. |

### Tenant isolation principles

| Principle | Implementation | Verified by |
|---|---|---|
| Each client has a dedicated catalog, schema, pipeline and Genie service | One catalog, schema, pipeline, Genie space and dashboard per client. Grants go to `fp-{client}-users`, plus `fp-{client}-b2b-guests` in B2B zones. | `isolation_checks`: artefacts, containment and Genie scope |
| A shared catalog holds Accenture internal data and data allowed to coexist | `finance_pulse_platform` holds the registry, run log, check results and approved aggregates. It contains no client rows. | Grants check |
| Client-specific catalogs and pipelines where client data requires isolation | The default for every client. Nothing in a client catalog is shared. | Containment check |
| Cross-client reporting only through an approved transformation into the shared catalog | `cross_client_benchmark` reads gold only from clients with `benchmark_opt_in: true`, and only when at least three are opted in. It writes anonymised percentiles. | The benchmark runs only after the isolation checks pass |
| Cross-client dashboards read the shared layer; client dashboards read isolated data | The benchmark table lives in the platform catalog. Each client's dashboard and Genie space reference only that client's catalog. | Genie scope check |

Client pipelines run as tasks of shared build jobs (at most 100 clients per shard), which share serverless compute. Each client's pipeline can also be run on its own (`--action client`). Independent per-client schedules are not the default.

---

## 6. Process flows

### Release pipeline

```mermaid
flowchart LR
  A[Branch + pull request] --> B[Tests + offline render<br/>of every target]
  B --> C[Plan per configured<br/>zone/env, posted to PR]
  C --> D[Merge to main]
  D --> E[Deploy + run in every<br/>zone's DEV]
  E --> F[Release tag]
  F --> G[Approval per zone<br/>GitHub environment]
  G --> H[Deploy + run in<br/>every zone's PROD]
  F -. hotfix .-> I[Hotfix branch from tag] --> B
```

Each zone/env has its own GitHub environment holding that workspace's host and its CI service principal (OAuth M2M). No credential is shared across accounts or metastores. A hotfix branches from the release tag, passes the same tests and plans, is released with its own tag, and is merged back to `main`.

### Change types

| Change | Edit | Dev plan | Prod plan |
|---|---|---|---|
| **New client** | `scripts/add_client.py --name "Litware Bank" --source-type sql_server`: adds the entry with `release: dev` and copies a mapping to edit | creates the client's catalog, volume, pipeline and dashboard; Genie follows once gold exists | no changes |
| **Promote** | delete the `release: dev` line | updates only the client's register task | creates the same resources |
| **Enhancement or correction (one client)** | edit `config/mappings/<client>.yml`, `conform`, `genie_instructions` or `entities` | updates that client's pipeline and task only | the same, at the next release |
| **Correction (shared code)** | edit `src/` | every client's pipeline picks up the change | the same, at the next release, or by hotfix |
| **Offboarding** | delete the client entry | deletes everything for that client | deletes compute, Genie and dashboard; **keeps** catalog, schema, tables and volume |
| **Data deletion** | add `{client, zone, env, approved_by, ticket}` under `decommission:` | n/a | deletes catalog and volume in that zone/env only |
| **Migration** | set `zones: [old, new]`, cut over, then `zones: [new]` | the client is created in the new zone, then removed from the old | the same, and old-zone data is kept until approved |
| **Move the project** | change `project.zones` | every client without its own `zones` follows | the same |
| **Pause** | `enabled: false` | compute and serving removed, data kept | the same |

`scripts/deploy.py --action plan` groups the bundle plan by client. When a shared job changes, it names the client tasks inside it (for example `jobs.fp_build_shard_01[register_northwind_retail]`), so a reviewer can confirm that a change touches only the intended client.

---

## 7. Deploying into the Accenture landing zones

**Prerequisites per zone and environment**

1. A workspace attached to the zone/env metastore, with a storage credential and external location covering `storage_root`.
2. A serverless SQL warehouse for Genie spaces and dashboards (`warehouse_id`).
3. A CI service principal with OAuth M2M, granted `CREATE CATALOG` on the metastore and workspace access (`ci_principal`).
4. Account-level groups `fp-{client}-users` and, in B2B zones, `fp-{client}-b2b-guests` synced from the tenant. In client-owned zones, groups come from the client's identity provider.
5. Lakeflow Connect connections for clients ingesting from databases or SaaS sources. Connections are per metastore, so one is needed per zone/env.

**First release**

1. Fill the zone's values in `config/environments.yml`. Placeholders block deployment.
2. Create GitHub environments `<zone>_<env>` and `<zone>_<env>_readonly` with `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`. Add required reviewers on the `_prod` environments.
3. Open a pull request. Tests run and a per-client plan is posted for every configured zone/env.
4. Merge, which deploys and runs dev in every configured zone. Then publish a release, which deploys prod after approval.
5. Onboard clients in waves with `add_client.py`. Each wave is built in dev, accepted, and promoted with the next release.

---

## 8. Command reference

```bash
python scripts/deploy.py --cloud gcp|azure|aws --tenant tfo|cio|<client tenant> --env dev|prod \
    [--action validate|plan|deploy|run|full|client|summary] [--client <catalog>] \
    [--profile <cli profile>] [--var key=value]
```

| Action | Effect |
|---|---|
| `validate` | `bundle validate --strict` for the target |
| `plan` | per-client summary of what the next deploy creates, updates or deletes |
| `deploy` / `run` | deploy the bundle / run the orchestrator (register → ingest → build → checks → benchmark) |
| `full` | deploy → run → deploy (adds Genie spaces for newly built clients) → run |
| `client` | rebuild one client's medallion pipeline (`--client <catalog>`) |

`scripts/add_client.py --name "<Client>" --source-type <type> [--zones <zone>] [--like <client>] [--currency EUR]` onboards a client. Tests: `python -m pytest -q tests`.

The reference workspaces used to validate the template are described in [`docs/DEMO.md`](docs/DEMO.md). They are run with `--mock`, which places each client in a prefixed schema on two test workspaces. `scripts/demo_reset.py` restores them to a fixed baseline.

---

## 9. Assumptions

- **Landing zones.** The zones are as described in section 1. `gcp_tfo` and `azure_tfo` regions, accounts and metastores are confirmed. `azure_cio`, `aws_tfo` and client-owned values are placeholders until provisioned.
- **Catalog naming.** There is one catalog per client, named after the client, with no environment suffix where dev and prod metastores are separate. A zone with one shared metastore sets `metastore_topology: shared`, and dev catalogs get `_dev`.
- **Identity.** Account-level groups are `fp-{client}-users` and `fp-{client}-b2b-guests`, with one CI service principal per zone/env.
- **Data.** Deploys never move data. Prod data is retained until a decommission approval names the client, zone and environment. Disaster recovery is not covered.
- **Ingestion.** Lakeflow Connect connections exist per metastore. Sources outside the four registered patterns are added as new source types.
- **Compute.** Serverless pipelines and jobs, and one SQL warehouse per zone/env.
- **Application.** The Finance Pulse backend and React application are deployed separately.
- **Release tooling.** GitHub Actions is provided. An Azure DevOps pipeline can run the same commands.
- **Environments.** Dev and prod only. A test environment is one more `envs` entry and target per zone.
- **Validation.** The template was validated end to end on two Databricks workspaces with simulated sources: onboarding, promotion, customisation, offboarding, approved deletion and portability. Metastore separation and per-client catalogs are validated by the offline render tests.
