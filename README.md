# Finance Pulse · Managed-Services Deployment Template

This repository is a [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) template for the Finance Pulse managed-services solution. It deploys ingestion, medallion pipelines, gold metric views, Genie spaces, AI/BI dashboards, jobs and **client-specific access control** to any client, cloud, tenant and environment from one code base.

Every operation is an edit to a control file on a feature branch, followed by plain `databricks bundle` commands that CI runs. No operator script exists. Deployments carry code and configuration only, and client data never moves with a deploy.

---

## 1. The deployment surface

| Dimension | What it means for Finance Pulse |
|---|---|
| **Multi-cloud** | GCP, Azure and AWS, across many accounts and regions. |
| **Multi-tenant** | The TFO internal tenant, the CIO tenant when a client mandates Entra B2B guest access, and **client-owned** Databricks accounts when a contract requires it. |
| **Multi-client** | Each client is a separate engagement with confidential financial data. Clients are onboarded several at a time, whenever contracts start, toward a portfolio of hundreds. |
| **Multi-environment** | Dev and prod sit in separate metastores and regions, and in some landing zones in separate accounts. Unity Catalog objects are never shared between dev and prod. |

A **landing zone** is one cloud × tenant combination. Each zone has a dev and a prod environment, and each environment has its own workspace, metastore, storage and service principals.

| Zone key | Cloud · tenant | Use | Dev | Prod | Status |
|---|---|---|---|---|---|
| `gcp_tfo` | GCP · TFO EU | must run on GCP, or no cloud preference | europe-west3 | europe-west1 | Confirmed: one account, two metastores |
| `azure_tfo` | Azure · TFO EU tenant | internal projects, no B2B access | westeurope | northeurope | Confirmed: two accounts, two metastores |
| `azure_cio` | Azure · CIO EU tenant | client mandates Entra B2B guest access | `<region>` | `<region>` | Placeholders |
| `aws_tfo` | AWS · TFO | projects that must run on AWS | `<region>` | `<region>` | Placeholders |
| `client_example` | client cloud · client-owned account | contract requires the client's own environment | `<region>` | `<region>` | Template: one copy per client-owned environment |

Five zones × two environments give ten bundle targets, `gcp_tfo_dev` … `client_example_prod`. All values live in [`config/environments.yml`](config/environments.yml). A target whose values are still `<placeholders>` is refused at `databricks bundle validate`.

Every client deployment is roughly **50% shared components and 50% per-client customisation**:

| Shared (same for every client) | Per client |
|---|---|
| Ingestion pattern per source type (SharePoint, SQL Server, SFTP, REST API) | Source system and connection |
| Canonical silver contract and **gold metric views** (KPI definitions) | Column mapping, custom transformations, KPI overrides |
| Genie space and dashboard design | Genie instructions, currency, licensed entities |
| Orchestration, release tagging, access policies, audit | Landing zone, release stage, client groups |

---

## 2. How the template works

```mermaid
flowchart LR
  subgraph "Control files (edited on a feature branch)"
    E[environments.yml<br/>where · identities · groups]
    C[clients.yml<br/>who · placement · KPI overrides]
    R[release.yml<br/>what is released, how]
    M[source_types.yml + mappings/]
  end
  S[src/ shared code<br/>pipelines · metric views · notebooks]
  G["resources/generator.py<br/>(run by the Databricks CLI)"]
  E --> G
  C --> G
  R --> G
  M --> G
  S --> G
  G --> T["databricks bundle validate · plan · deploy · run<br/>-t &lt;zone&gt;_&lt;env&gt;"]
```

1. **Declarative.** The bundle describes the complete desired state of one zone/env: every client placed there and every shared component. A deploy converges the workspace to that state.
2. **Parameterised.** Hosts, metastores, regions, storage roots, groups and service principals come from `environments.yml`, never from code. The generator is part of the bundle: `databricks bundle` runs it during `validate`, `plan` and `deploy` ([Python support for bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/python/)).
3. **Promoted, not rebuilt.** The same commit is planned on every pull request, deployed to every enabled zone's dev on merge, and released to prod behind an approval per zone.
4. **Closed by default.** Every client table is unreadable until the release job tags it. The access model is in section 4.
5. **Protected.** Prod client catalogs, schemas and volumes carry `lifecycle.prevent_destroy`. A client removed from configuration keeps its data until a named decommission approval exists.

---

## 3. Project structure

```
config/
  environments.yml       landing zones × env: host, account, metastore, region, warehouse,
                         storage root, service principals per duty, groups
  clients.yml            MASTER CONTROL FILE: clients, placement, release stage, KPI
                         overrides, pause, decommission approvals
  release.yml            DATA RELEASE MANIFEST: governed tags, release status per table
  source_types.yml       ingestion pattern registry: bronze reader, default ingestion mode,
                         direct connector and its required settings per source type
  mappings/<client>.yml  per-client source columns -> canonical silver contract
resources/generator.py   renders every per-client and platform resource for the target
src/
  ingest/                direct connectors: rest_api, jdbc_extract, graph_api, sftp_pull
  pipelines/bronze/      one module per source type (shared)
  pipelines/silver/      mapping-driven conform + custom/<client>_<entity>.py overrides
  pipelines/fp_lib/      canonical contract (one `client` column), expectations
  metric_views/          GOLD: shared metric view definitions (finance_pnl, ap_payables)
  dashboards/            AI/BI dashboard template over the metric views
  notebooks/             registration, access policies, release tagging,
                         access sync, governance audit, support access, isolation
                         checks, cross-client benchmark
databricks.yml           bundle, variables, ten targets <zone>_<env>
tests/                   CI gates: control files, release manifest and tagging rules,
                         metric views, offline render of every target
.github/workflows/       PR: test + validate + plan · main: dev · release: prod
```

### What each target deploys

| Per client | Per zone/env |
|---|---|
| Catalog `<client>` with schemas `finance` and `support`, and a `landing` volume | Catalog `finance_pulse_platform.control`: registry, run log, isolation results, governance findings, benchmarks |
| Ingestion by mode: Lakeflow Connect gateway and pipeline, a direct-connection task with its secret scope, or none for delivered files | `fp_orchestrator`: policies → access sync → build → release → checks → benchmark |
| Serverless medallion pipeline (bronze → silver) | `fp_build_shard_NN` and `fp_release_shard_NN`, at most 100 clients each |
| Gold metric views `finance_pnl` and `ap_payables` | `fp_access_sync`, `fp_governance_audit`, `fp_support_access`, `fp_support_safety_net`, `fp_governance_setup` |
| Genie space and AI/BI dashboard over the metric views | |
| Grants for the client group(s) and the duty service principals | |

### Ingestion modes

Each client's `ingestion` selects how data reaches its landing volume or bronze; the default comes from its `source_type`. Every mode lands data in the same shape, so the bronze reader, silver contract and metric views are identical whichever mode a client uses.

| Mode | Use when | What the template deploys | Runs as |
|---|---|---|---|
| `lakeflow_connect` | A managed connector exists for the source and a Unity Catalog connection exists in the metastore (`connection:` block) | Ingestion gateway and managed ingestion pipeline writing `lfc_<entity>` | `ingest_sp` |
| `direct` | No managed connector or connection is available, or the source is a client API: REST APIs, JDBC databases, Microsoft Graph, SFTP servers | Ingest task running the source type's connector in `src/ingest/`, and a secret scope `fp_<client>` readable only by `ingest_sp` | `ingest_sp` |
| `external` | The client or a storage sync delivers files | No ingest task; Auto Loader reads the landing volume | `ingest_sp` |

A direct connection keeps two kinds of value apart. Connection settings (`direct:` in `clients.yml`, for example `base_url` and `endpoints`, or `url`, `tables` and `watermark_column`) are reviewed in the pull request. Credentials are written once to the client's secret scope by the credential owner and never appear in the repository; a CI test rejects credential-like keys in `direct:`. `direct_requires` in `source_types.yml` lists the settings each connector needs, and the generator refuses a client that omits one. Serverless egress to the source must be allowed by the workspace's network policy or [network connectivity configuration](https://docs.databricks.com/aws/en/security/network/serverless-network-security/).

A new kind of direct source is one connector notebook in `src/ingest/` and one `source_types.yml` entry, then reused by every client of that type.

### Gold layer: metric views

KPIs are defined once as Unity Catalog [metric views](https://docs.databricks.com/aws/en/metric-views/) in [`src/metric_views/`](src/metric_views). Dashboards, Genie spaces and the cross-client benchmark all query them with [`MEASURE()`](https://docs.databricks.com/aws/en/sql/language-manual/functions/measure), so a KPI means the same thing everywhere it appears. Ratios such as gross margin % are composed from base measures and divided last, so they stay correct at any grain.

A client whose KPI logic differs overrides only that measure in `clients.yml`. Every other KPI stays shared:

```yaml
- name: Fabrikam Logistics
  metrics:
    finance_pnl:
      measures:
        - name: opex     # replaces the shared definition of opex for this client only
          expr: "SUM(amount) FILTER (WHERE account_category IN ('OPEX', 'OTHER'))"
```

An override with an existing name replaces the shared definition, and a new name adds a client-specific KPI. CI verifies every client's resulting definition, and an override can never remove a shared KPI. The metric views are not materialized: materialization is not supported when source tables carry row filters or ABAC policies ([materialization limitations](https://docs.databricks.com/aws/en/metric-views/materialization)).

---

## 4. Access model: Secure by Design

The template implements the Secure by Design client data protection policy, which is ABAC on Unity Catalog with governed tags. Permissions are derived from the control files and applied by service principals. No person grants access by hand.

### Identities (one set per zone/env, in `environments.yml`)

| Identity | Duty | Runs |
|---|---|---|
| `deploy_sp` | CI/CD identity. Runs `bundle deploy`, owns client catalogs, attaches the access policies | `fp_orchestrator` |
| `ingest_sp` | Only writer of client data | every pipeline, `fp_build_shard_NN` |
| `release_sp` | Applies, rechecks and removes release tags; publishes metric views | `fp_release_shard_NN`, `fp_governance_audit` |
| `access_sp` | Maintains `gov.sec.client_access` and time-boxed support access | `fp_access_sync`, `fp_support_access`, `fp_support_safety_net` |
| `gov_sp` | Member of `gov_admins`; creates the `gov.sec` objects | `fp_governance_setup` |

People hold read privileges only: `USE CATALOG`, `USE SCHEMA` and `SELECT` on their own client's catalog. They hold no `CREATE TABLE` outside the support schema, and nothing on landing volumes. Jobs and pipelines declare `run_as` per duty, and every policy exempts these principals. A pipeline's run-as identity must be exempt so that a refresh never stores filtered data ([ABAC requirements](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements)).

### Policies attached to every client catalog (`secure_catalogs`, run as `deploy_sp`)

| Policy | Row filter (`gov.sec`) | Applies to |
|---|---|---|
| A `fp_block_unreleased` | `deny_all()` | tables without a `release_status` tag: **0 rows** to people |
| B `fp_client_rls` | `client_filter(<column tagged client_scope = client_id>)` | `release_status = client_rls` |
| S `fp_support_only` | `support_only()` (`support_active` members) | `release_status = support` (the support schema) |

All three are [catalog-level ABAC row filter policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policies) on `account users`, with an `EXCEPT` list naming the duty service principals and `gov_admins`, plus `support_all` for Policy S. Catalog-level policies apply to tables created later as soon as their tags match.

### Release path for every table

```mermaid
flowchart LR
  A[Table declared in<br/>release.yml, same PR] --> B[CI tagging rules pass]
  B --> C[deploy_sp deploys;<br/>ingest_sp pipeline builds]
  C --> D[Table exists<br/>CLOSED by Policy A]
  D --> E[release_sp: column tag,<br/>then release tag]
  E --> F[Released:<br/>Policy B filters rows]
  F --> G[Hourly recheck;<br/>untag + alert on drift]
```

[`config/release.yml`](config/release.yml) declares every table the pipeline creates:

| Release | Tables | Meaning |
|---|---|---|
| `client_rls` | `silver_gl_entries`, `silver_ap_invoices` | exactly one client column, `client`, tagged `client_scope = client_id` |
| `open` | metric views `finance_pnl`, `ap_payables` | no client column; their rows come from the released, filtered silver tables |
| `closed` | `bronze_*`, `lfc_*` | pipeline-internal, never released |

The release job re-applies tags after every build and verifies that each released client table has exactly one tagged client column. If a check fails, it removes the release tag (the table closes again) and fails, which alerts the platform team. `fp_governance_audit` runs the same recheck hourly. It also alerts on governed-tag changes made by people, on catalogs created by anyone other than `deploy_sp`, and on tables still closed after six hours. CI ([`tests/test_release_manifest.py`](tests/test_release_manifest.py)) blocks a merge in four cases:

- a client table does not declare exactly one client column;
- a table with several client-like columns does not name its filter column;
- a table is undeclared or not explicitly `open` or `closed`;
- a tag value is not an allowed value.

### Client access

`clients.yml` is the source of truth. For every client placed in a zone/env, the bundle grants the client group(s) `fp-{client}-users` (and `fp-{client}-b2b-guests` in the CIO zone) on the client's catalog, Genie space and dashboard. `fp_access_sync` writes the same mapping to `gov.sec.client_access`, the table that `client_filter` reads. Rows of offboarded or moved clients are deleted on the next run.

Genie spaces query as the end user ([Genie data access](https://docs.databricks.com/aws/en/genie-agents/concepts)). Dashboards are published with `embed_credentials: false`, so viewers also query with their own identity and the client filter applies to them.

### Support access

The `support` schema in each client catalog is tagged `release_status = support`. Members of `support_active` may create tables there, and nowhere else. Access is granted against a ticket and expires automatically: `fp_support_access` adds the engineer to `support_active` and the client group for at most 72 hours. The hourly `fp_support_safety_net` removes expired access and drops support tables older than the retention. When groups are synced from the identity provider (`groups_managed_by: idp`), the jobs record the request and name the change to make in the IdP. The safety net then alerts while an expired grant is still in effect.

### Out of scope (Beta or non-deterministic)

The template does not use automatic tag assignment, tag propagation, custom classifiers, DENY policies, metastore-level ABAC or AI column detection.

---

## 5. Prerequisites

**Once per Databricks account (account admin)**

1. Create [governed tags](https://docs.databricks.com/aws/en/admin/governed-tags) `client_scope` (allowed value `client_id`) and `release_status` (`client_rls`, `open`, `support`).
2. Grant `ASSIGN` on both tags only to each zone/env's `deploy_sp` and `release_sp`, and to `gov_admins` ([governed tag permissions](https://docs.databricks.com/aws/en/admin/governed-tags/manage-permissions)).
3. Create account groups `fp-gov-admins`, `fp-support-active` and `fp-support-all`, or the names set under `governance` in `environments.yml`. Add each `gov_sp` to `fp-gov-admins`.

**Once per zone/env**

1. A workspace on the zone/env metastore, with a storage credential and external location covering `storage_root`.
2. A serverless SQL warehouse (`warehouse_id`). Grant `CAN USE` to the client groups, because dashboards query as the viewer.
3. Five service principals (`identities`) with OAuth secrets:
   - `deploy_sp` needs `CREATE CATALOG` on the metastore, and the `servicePrincipal/user` role on the other four, so that it can set `run_as`.
   - `release_sp` needs `SELECT` on `system.access.audit`.
   - Store the OAuth secret of `access_sp` in the secret scope `fp_access` (`client_id`, `client_secret`). Grant `access_sp` group-manager rights on `fp-support-active` and the client groups when `groups_managed_by: databricks`.
4. For `lakeflow_connect` clients, a Unity Catalog connection per source in each metastore. For `direct` clients, serverless egress to the source host (network policy or network connectivity configuration).
5. GitHub environments `<zone>_<env>` and `<zone>_<env>_plan`. Each holds the variable `DATABRICKS_HOST` and the secrets `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` of `deploy_sp`. Add required reviewers to every `<zone>_prod` environment.

**Enable a zone**

```bash
# config/environments.yml: replace every <placeholder> of the zone, then:
databricks bundle validate --strict -t <zone>_dev
databricks bundle deploy -t <zone>_dev
databricks bundle run fp_governance_setup -t <zone>_dev     # once per metastore (runs as gov_sp)
# repeat for <zone>_prod, then add the zone to the repository variable FP_ZONES
```

---

## 6. Operating the template

Each change is a pull request. Locally, `databricks bundle validate --strict -t <target>` and `databricks bundle plan -t <target>` show the effect before pushing. After the pull request is opened, CI runs the tests and posts the plan for every enabled zone/env. Merging deploys to dev, and publishing a release deploys to prod. In the commands below, `<target>` is `<zone>_<env>`.

### Onboard a new client

1. Create `config/mappings/<client>.yml`. It maps the client's source columns to the contract; copy the mapping of a client with the same `source_type`.
2. Append the client to `clients:` in `config/clients.yml` with `name`, `source_type`, `mapping` and `release: dev`. Add `zones:` if the client does not use `project.zones`. Choose the ingestion mode (section 3): `connection:` for Lakeflow Connect, or `ingestion: direct` with a `direct:` block of connection settings.
3. If the client's KPI logic differs, add a `metrics:` override (section 3).
4. Request the account group `fp-<client>-users` from the identity team (and `fp-<client>-b2b-guests` in `azure_cio`).
5. Check and deploy:
   ```bash
   databricks bundle validate --strict -t <zone>_dev
   databricks bundle plan -t <zone>_dev          # new catalog, schemas, volume, pipeline, dashboard
   databricks bundle deploy -t <zone>_dev
   databricks bundle run fp_orchestrator -t <zone>_dev
   databricks bundle deploy -t <zone>_dev        # adds the Genie space once the metric views exist
   ```
   For a direct connection, the first deploy creates the secret scope `fp_<client>`. The credential owner then stores the source credentials once per zone/env, for example `databricks secrets put-secret fp_<client> client_secret`, before the orchestrator runs.
   The client's tables are created closed. They are released, and readable only by the client's group, when the orchestrator's release step finishes.

### Promote a client from dev to prod

1. In `config/clients.yml`, remove `release: dev` from the client (the default is `prod`).
2. Merge, then publish a release. CI runs, per enabled zone and after approval:
   ```bash
   databricks bundle deploy -t <zone>_prod
   databricks bundle run fp_orchestrator -t <zone>_prod
   databricks bundle deploy -t <zone>_prod
   ```

### Modify an existing client

| Change | Edit | Effect in `bundle plan` |
|---|---|---|
| Source column mapping | `config/mappings/<client>.yml` | that client's pipeline configuration only |
| Custom transformation | `conform: {<entity>: custom/<client>_<entity>.py}` plus the module | that client's pipeline libraries only |
| KPI logic | `metrics:` override in `clients.yml` | that client's release task only |
| Genie behaviour | `genie_instructions:` | that client's Genie space only |
| Licensed entities, currency | `entities:`, `currency:` | that client's pipeline and register task |
| Pause | `enabled: false` | compute and serving removed, data and access kept |

Then:
```bash
databricks bundle plan -t <zone>_dev      # confirm only the intended client changes
databricks bundle deploy -t <zone>_dev
databricks bundle run fp_orchestrator -t <zone>_dev
```

### Change shared logic for all clients

- **Pipelines:** edit `src/pipelines/`.
- **KPI definitions:** edit `src/metric_views/<view>.yml`.
- **New table:** add the table to `config/release.yml` in the same pull request. A table missing from the manifest fails CI.

```bash
databricks bundle validate --strict -t <zone>_dev
databricks bundle deploy -t <zone>_dev
databricks bundle run fp_orchestrator -t <zone>_dev
```

### Offboard a client

1. Delete the client's entry from `config/clients.yml`.
2. Deploy:
   ```bash
   databricks bundle plan -t <zone>_prod     # removes pipeline, jobs tasks, Genie, dashboard, client grants
   databricks bundle deploy -t <zone>_prod
   databricks bundle run fp_orchestrator -t <zone>_prod   # deletes its gov.sec.client_access rows
   ```
   In prod, the client's catalog, schemas, tables and volume are **retained**, with no client access. In dev, they are removed.

### Delete an offboarded client's data

1. Add an approval under `decommission:` in `config/clients.yml`: `{client: <client>, zone: <zone>, env: prod, approved_by: "<name>", ticket: "<change>"}`.
2. Deploy:
   ```bash
   databricks bundle plan -t <zone>_prod     # shows the catalog and volume deletion for that zone/env only
   databricks bundle deploy -t <zone>_prod
   ```

### Move a client to another cloud, tenant or its own account

1. Set the client's `zones: [<old_zone>, <new_zone>]` and deploy both zones. The client is built in the new zone from its own sources, because data does not move with a deploy.
2. After cut-over, set `zones: [<new_zone>]` and deploy both zones again. The old zone keeps the data until a `decommission` approval exists.
```bash
databricks bundle deploy -t <new_zone>_prod && databricks bundle run fp_orchestrator -t <new_zone>_prod
databricks bundle deploy -t <old_zone>_prod
```

### Port the solution to a new cloud or a client-owned account

1. Copy the `client_example` block in `config/environments.yml` to a new zone key, for example `client_litware`. Set `cloud`, `tenant`, the hosts, account, metastore, region, warehouse, `storage_root`, `identities` and `governance` groups.
2. Add two targets to `databricks.yml`:
   ```yaml
   client_litware_dev:
     variables: {zone: client_litware, env: dev}
   client_litware_prod:
     mode: production
     variables: {zone: client_litware, env: prod, protect_data: "true", pause_schedule: UNPAUSED}
   ```
3. Place the client with `zones: [client_litware]` in `config/clients.yml`.
4. Complete the prerequisites for the new account and zone (section 5), then:
   ```bash
   databricks bundle validate --strict -t client_litware_dev
   databricks bundle deploy -t client_litware_dev
   databricks bundle run fp_governance_setup -t client_litware_dev
   databricks bundle run fp_orchestrator -t client_litware_dev
   ```
5. Add `client_litware` to `FP_ZONES` so that CI plans and releases it.

### Grant time-boxed support access

```bash
databricks bundle run fp_support_access -t <zone>_prod \
  --params action=grant,ticket_id=INC-1234,client=<client>,user_name=<engineer email>,hours=24
databricks bundle run fp_support_access -t <zone>_prod --params action=revoke,ticket_id=INC-1234
```
Support tables go in `<client>.support` and should be named after the ticket, for example `inc_1234_analysis`. Revocation, expiry and the safety net drop them.

### Hotfix

1. Branch from the release tag and apply the fix.
2. Open a pull request: the same tests and plans run.
3. Publish a release from the branch, approve it per zone, and merge the branch back to `main`.

### Run one client's build

```bash
databricks bundle run cl_<client>_medallion -t <target>
```

---

## 7. Release pipeline

```mermaid
flowchart LR
  A[Feature branch:<br/>edit control files] --> B[PR: tests +<br/>validate + plan]
  B --> C[Merge to main]
  C --> D[deploy + run<br/>every zone's DEV]
  D --> E[Publish release]
  E --> F[Approval per zone]
  F --> G[deploy + run<br/>every zone's PROD]
```

[`.github/workflows/finance-pulse.yml`](.github/workflows/finance-pulse.yml) contains only `databricks bundle validate`, `plan`, `deploy` and `run` steps, with `pytest` as the gate. Each target authenticates as its own `deploy_sp` through OAuth M2M ([CI/CD with bundles](https://docs.databricks.com/aws/en/dev-tools/ci-cd/)). An Azure DevOps pipeline can run the same commands.

---

## 8. Architecture mapping and isolation

| Architecture layer | Produced by the template |
|---|---|
| Sources (data lake, databases, SharePoint, client applications, SFTP) | `source_types.yml` registers each pattern; a client's `source_type` selects one |
| Integration (Lakeflow Connect, direct connection or file delivery) | Lakeflow Connect gateway and pipeline, a direct-connection task (REST API, JDBC, Microsoft Graph, SFTP) with a per-client secret scope, or the landing volume |
| Catalog per client (bronze → silver → gold) | Catalog `<client>`; bronze and silver in one serverless pipeline; gold metric views |
| Serving (SQL warehouse, dashboards, Genie) | Per client Genie space and dashboard over its metric views |
| Finance Pulse backend and React app | Deployed separately; the `v_my_client` routing view resolves a user's client by group membership |
| Logging, monitoring, alerts | `finance_pulse_platform.control` tables; failure emails to `alert_emails` |

| Isolation principle | Implementation | Verified by |
|---|---|---|
| Dedicated catalog, pipeline and Genie space per client | catalog grants to the client group only | `isolation_checks`: grants, Genie scope |
| Closed by default; rows filtered to the client | Policies A, B, S; release manifest | release recheck, governance audit, CI tagging rules |
| No client rows in the shared catalog | `finance_pulse_platform` holds metadata and anonymised aggregates | containment check |
| Cross-client reporting only through an approved transformation | `cross_client_benchmark` reads metric views of opted-in clients, minimum three, and writes percentiles | runs only after isolation checks pass |

---

## 9. Assumptions

- **Landing zones.** As in section 1. `azure_cio`, `aws_tfo` and client-owned values are placeholders until provisioned.
- **Catalog naming.** One catalog per client, named after the client. A zone with one metastore shared by dev and prod sets `metastore_topology: shared`, and dev catalogs get `_dev`.
- **Identity.** Account-level groups `fp-{client}-users` and `fp-{client}-b2b-guests`. Five service principals per zone/env, one per duty.
- **Governed tags.** Created and permissioned once per account by an account admin; the bundle applies them but does not create them.
- **Data.** Deploys never move data. Prod data is retained until a decommission approval names the client, zone and environment. Disaster recovery is not covered.
- **Ingestion.** Lakeflow Connect where a managed connector and connection exist; otherwise a direct connection from serverless compute, or file delivery to the landing volume.
- **Compute.** Serverless pipelines and jobs, and one SQL warehouse per zone/env. ABAC-protected tables require serverless or Databricks Runtime 16.4 and above.
- **Application.** The Finance Pulse backend and React application are deployed separately.
- **Environments.** Dev and prod. A test environment is one more `envs` entry and target pair per zone.
