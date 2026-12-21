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

![Control files and shared code feed the generator, which the bundle CLI runs per target](docs/images/how_it_works.png)

<sub>Diagram source: [`docs/diagrams/how_it_works.mmd`](docs/diagrams/how_it_works.mmd)</sub>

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

### Client placement: catalog per client or schema per client

The zone key `client_container` selects how clients are placed. The pipelines, jobs, Genie spaces and dashboards are the same in both modes; only the names of the containers differ.

| | `catalog` (default) | `schema` |
|---|---|---|
| Client data | catalog `<client>`, schemas `finance` and `support` | schemas `<client>` and `<client>_support` in the existing zone catalog `container_catalog` |
| Platform control | catalog `finance_pulse_platform.control` | schema `fp_control` in `container_catalog` (`platform_schema` overrides) |
| Governance objects | catalog `gov.sec` | schema `fp_sec` in `container_catalog` (`governance_schema` overrides) |
| Who creates the containers | `deploy_sp` (`CREATE CATALOG` on the metastore) | the zone catalog exists; `deploy_sp` creates schemas only |
| Access policies | attached to each client catalog | attached to each client's two schemas |
| Typical use | dedicated metastore per zone/env | a client- or tenant-provided catalog, or no `CREATE CATALOG` on a shared metastore |

```yaml
# config/environments.yml, schema per client
my_zone:
  client_container: schema
  container_catalog: finance_pulse     # existing catalog owned by the tenant
  platform_schema: fp_control          # optional, needed when two zones share one catalog
  governance_schema: fp_sec            # optional
```

With a shared metastore topology, the dev schemas carry the `_dev` suffix (`<client>_dev`, `fp_control_dev`), and the pipelines too, so dev and prod can share one workspace. The bundle variable `access_policies` (default `"true"`) can be set to `"false"` on a target to skip the access policies, for example in a workspace where the governed tags are not yet available. The client group grants and `gov.sec.client_access` are maintained in both cases.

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

![Release path of a table: declared, built closed, tagged, filtered, rechecked](docs/images/release_path.png)

<sub>Diagram source: [`docs/diagrams/release_path.mmd`](docs/diagrams/release_path.mmd)</sub>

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

`clients.yml` is the source of truth. For every client placed in a zone/env, the bundle grants the client group(s) `fp-{client}-users` (and `fp-{client}-b2b-guests` in the CIO zone) on the client's catalog, Genie space and dashboard. A client entry may list its principals explicitly with `groups: [<group>, …]`; an entry may also be a user e-mail or a service principal application ID. In schema mode, `fp_access_sync` also grants `USE CATALOG` on the zone catalog to each client group. `fp_access_sync` writes the same mapping to `gov.sec.client_access`, the table that `client_filter` reads. Rows of offboarded or moved clients are deleted on the next run.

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
3. Create account groups `fp-gov-admins`, `fp-support-active`, `fp-support-all` and `fp-platform-operators`, or the names set under `governance` in `environments.yml`. Add each `gov_sp` to `fp-gov-admins`. Members of `fp-platform-operators` may trigger the platform jobs and client pipelines but cannot change them.

**Once per zone/env**

1. A workspace on the zone/env metastore, with a storage credential and external location covering `storage_root`.
2. A serverless SQL warehouse (`warehouse_id`). Grant `CAN USE` to the client groups, because dashboards query as the viewer.
3. Five service principals (`identities`) with OAuth secrets:
   - `deploy_sp` needs `CREATE CATALOG` on the metastore, and the `servicePrincipal/user` role on the other four, so that it can set `run_as`.
   - `release_sp` needs `SELECT` on `system.access.audit`.
   - Store the OAuth secret of `access_sp` in the secret scope `fp_access` (`client_id`, `client_secret`). Grant `access_sp` group-manager rights on `fp-support-active` and the client groups when `groups_managed_by: databricks`.
4. The deployment folder `/Workspace/finance_pulse`, created once per workspace: `CAN_MANAGE` for `deploy_sp`, `CAN_READ` for `ingest_sp`, `release_sp`, `access_sp` and `gov_sp`. Jobs and pipelines run as these principals and read the deployed notebooks from this folder.
5. The `workspace-access` and `databricks-sql-access` entitlements for the five service principals, directly or through a group. `deploy_sp` reads the Genie spaces in `isolation_checks`.
6. Schema mode only: `USE CATALOG` on `container_catalog` for the five service principals, `USE SCHEMA` and `SELECT` for `deploy_sp`, `CREATE SCHEMA` for `deploy_sp` and `gov_sp`, and `MANAGE` for `access_sp` and `gov_sp`, which grant `USE CATALOG` to the client groups and to `account users`.
7. For `lakeflow_connect` clients, a Unity Catalog connection per source in each metastore. For `direct` clients, serverless egress to the source host (network policy or network connectivity configuration).
8. GitHub environments `<zone>_<env>` and `<zone>_<env>_plan`. Each holds the variable `DATABRICKS_HOST` and the secrets `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` of `deploy_sp`. Add required reviewers to every `<zone>_prod` environment.

**Once per laptop (data engineer)**

```bash
# Databricks CLI v1.25.0 or later, the version the template is tested with (https://docs.databricks.com/aws/en/dev-tools/cli/install), then in the repository root:
uv venv .venv && uv pip install --python .venv/bin/python databricks-bundles==1.25.0 databricks-sdk pyyaml pytest
.venv/bin/python -m pytest -q tests          # the same gate CI runs
```

**Enable a zone:** flow 6.1.

---

## 6. Process flows

Seven flows cover the life of every client. Each flow is a sequence of edits to the control files, reviewed in a pull request, followed by `databricks bundle` commands. CI runs the deploy and run commands. People run `validate` and `plan` locally, and trigger the few jobs listed below.

### 6.0 Conventions used in every flow

**Where each step happens**

| Label | Meaning |
|---|---|
| **Laptop** | A clone of this repository on a feature branch, with the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) and the `.venv` from section 5 (once per laptop) |
| **GitHub** | Pull request, Actions run, environments and repository variables of this repository |
| **Account console** | The Databricks account of the zone/env (account admin) |
| **Workspace** | The workspace of the zone/env, opened in a browser |
| **Identity provider** | Microsoft Entra ID or Google Workspace, where client groups are maintained |

**Local authentication.** Create one CLI profile per target, named after the target, against the host in `environments.yml`:

```bash
databricks auth login --host <host of the zone/env> --profile <zone>_<env>    # once per target
databricks bundle validate --strict -t <zone>_<env> -p <zone>_<env>
```

The generator refuses a profile whose host differs from the target's host. Local identities need read access to the workspace and its catalogs, and membership of the operators group (`fp-platform-operators`) to trigger jobs. Deploys to dev and prod run only in CI, as the target's `deploy_sp`.

**Commands**

| Command | Run by | What it does |
|---|---|---|
| `databricks bundle validate --strict -t <target>` | Laptop, CI | Renders every resource of the target from the control files. Fails on placeholders, a wrong host, unknown keys or invalid client entries |
| `databricks bundle plan -t <target>` | Laptop, CI | Lists every resource the next deploy creates, updates or deletes. The reviewer checks that only the intended clients change |
| `databricks bundle deploy --auto-approve -t <target>` | CI | Applies the plan as `deploy_sp`. `--auto-approve` confirms deletions in a non-interactive run; prod data is still protected by `prevent_destroy` |
| `databricks bundle run fp_orchestrator -t <target>` | CI, operators | Attaches policies, syncs client access, builds and releases every placed client, then runs the isolation checks |
| `databricks bundle run fp_governance_setup -t <target>` | Operators | Creates the `gov.sec` functions and access table. Once per metastore |
| `databricks bundle run cl_<client>_medallion -t <target>` | Operators | Rebuilds one client's pipeline |
| `databricks secrets put-secret fp_<client> <key> -p <target>` | Credential owner (workspace admin) | Prompts for and stores one source credential of a direct-connection client. Only `ingest_sp` holds `READ` on the scope; workspace admins manage it |

**Targets and names.** `<target>` is `<zone>_<env>`, for example `azure_tfo_prod`. `<client>` is the catalog name: the lower-snake form of the client's `name`, for example `litware_bank` for "Litware Bank".

**What triggers CI**

| Event in GitHub | CI runs | For |
|---|---|---|
| Pull request opened or updated | `pytest`, then `validate` and `plan` | every zone in `FP_ZONES`, dev and prod |
| Merge to `main` | `deploy`, `run fp_orchestrator`, `deploy` | every zone's dev |
| Release published | the same three commands, after approval | every zone's prod, one approval per zone |

The second `deploy` creates Genie spaces for clients whose metric views were published by the run before it.

---

### 6.1 First client deployment in a landing zone

Used once per landing zone: the first time the template is deployed to a zone, together with its first client.

![First client deployment](docs/images/flow1_first_deployment.png)

**Step 1** · Account console · account admin

Create the governed tags `client_scope` (value `client_id`) and `release_status` (`client_rls`, `open`, `support`). Grant `ASSIGN` to each env's `deploy_sp` and `release_sp` and to `fp-gov-admins`. Create `fp-gov-admins`, `fp-support-active`, `fp-support-all` and `fp-platform-operators`; add each `gov_sp` to `fp-gov-admins`.

> **Parameters and effect.** Tags carry the release decision that the access policies read. Once per account (section 5).

**Step 2** · Account console, workspace · platform team

Per env: workspace on the env's metastore, storage credential and external location covering `storage_root`, serverless SQL warehouse, five service principals with OAuth secrets, entitlements and the rights in section 5, the folder `/Workspace/finance_pulse` with its permissions, secret scope `fp_access`.

> **Parameters and effect.** `deploy_sp` needs `CREATE CATALOG` (catalog mode) and the `servicePrincipal/user` role on the other four, so it can set `run_as`. Any person who deploys outside CI needs the same role. The other four read the deployed notebooks through `CAN_READ` on the folder.

**Step 3** · Laptop · platform team

Replace every `<placeholder>` of the zone in `config/environments.yml`, then:

```bash
databricks bundle validate --strict -t <zone>_dev -p <zone>_dev
databricks bundle validate --strict -t <zone>_prod -p <zone>_prod
```

> **Parameters and effect.** `host`, `account_id`, `metastore_id`, `region`, `warehouse_id`, `storage_root` (`{client}` becomes the catalog name), `identities` (application IDs), `group_template`, `b2b`, `groups_managed_by`, `governance`.

**Step 4** · GitHub · repository admin

Create environments `<zone>_dev`, `<zone>_dev_plan`, `<zone>_prod`, `<zone>_prod_plan`. Each gets variable `DATABRICKS_HOST` and secrets `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` of that env's `deploy_sp`. Add required reviewers to `<zone>_prod`. Add the zone to the repository variable `FP_ZONES`.

> **Parameters and effect.** `FP_ZONES` is a JSON list, for example `["azure_tfo"]`. Only listed zones are planned and deployed.

**Step 5** · GitHub, laptop · platform team

Open and merge the pull request. CI deploys the platform resources to dev. Its orchestrator step fails on this first run, because `gov.sec` does not exist yet. Create it, then rerun the orchestrator:

```bash
databricks bundle run fp_governance_setup -t <zone>_dev -p <zone>_dev
databricks bundle run fp_orchestrator -t <zone>_dev -p <zone>_dev
```

> **Parameters and effect.** `fp_governance_setup` runs as `gov_sp` and creates `gov.sec.client_access`, `client_filter`, `deny_all` and `support_only`. It is needed once per metastore. With `genie_mode: auto`, a client's Genie space is created by the first deploy after its metric views exist, so the next CI deploy (or `databricks bundle deploy`) adds the Genie spaces.

**Step 6** · Laptop, GitHub · data engineer

Add the first client with `release: dev` (flow 6.2, steps 1 to 6). CI builds it in dev.

> **Parameters and effect.** `release: dev` keeps the client out of prod. The prod plan shows no client resources.

**Step 7** · GitHub, laptop · release manager

Publish a release and approve `<zone>_prod`. As in dev, the first orchestrator step fails until governance exists:

```bash
databricks bundle run fp_governance_setup -t <zone>_prod -p <zone>_prod
databricks bundle run fp_orchestrator -t <zone>_prod -p <zone>_prod
```

Promote the client (flow 6.2, step 7).

> **Parameters and effect.** The first prod run creates platform resources only; the client follows when `release: dev` is removed.


**Acceptance for the zone.** In dev, a member of `fp-<client>-users` reads rows from `<client>.finance.silver_gl_entries`. A user outside the group reads zero rows. The `isolation_checks` task of `fp_orchestrator` succeeds.

**Impact of the flow**

| Target | Step | Created | Changed | Deleted | Data written |
|---|---|---|---|---|---|
| `<zone>_dev` | 5 · first deploy | platform control catalog `finance_pulse_platform.control` (schema mode: schema `fp_control`); jobs `fp_orchestrator`, `fp_build_shard_01`, `fp_release_shard_01`, `fp_access_sync`, `fp_governance_setup`, `fp_governance_audit`, `fp_support_access`, `fp_support_safety_net`, with run permissions | none | none | none |
| `<zone>_dev` | 5 · `fp_governance_setup` | catalog `gov` with schema `sec` (schema mode: schema `fp_sec`), tables `client_access` and `support_access`, functions `client_filter`, `deny_all`, `support_only` | grants on these objects | none | none |
| `<zone>_dev` | 6 · first client | catalog `<client>` with schemas `finance` and `support` (schema mode: schemas `<client>` and `<client>_support`); `landing` volume; pipeline `fp_<client>_medallion`; dashboard; Genie space (next deploy); secret scope `fp_<client>` for `direct`; gateway and ingestion pipeline for `lakeflow_connect` | every platform job (the client's tasks are added) | none | bronze and silver tables, metric views `finance_pnl` and `ap_payables`, release tags, registry and `client_access` rows, isolation results |
| `<zone>_prod` | 7 | the same platform objects as dev; the client's objects once `release: dev` is removed | none | none | as in dev, in the prod metastore |

---

### 6.2 New client in an existing zone

![New client](docs/images/flow2_new_client.png)

**Step 1** · Identity provider · identity team

Create `fp-<client>-users`, and `fp-<client>-b2b-guests` in zones with `b2b: true`. Sync both to the Databricks account.

> **Parameters and effect.** Grants reference these groups; a deploy fails if a group does not exist.

**Step 2** · Laptop · data engineer

Create `config/mappings/<client>.yml` by copying a client with the same `source_type`. Append the client to `config/clients.yml`, for example:

```yaml
- name: Litware Bank
  source_type: sql_server
  mapping: litware_bank.yml
  release: dev
  ingestion: direct
  direct: {url: "jdbc:sqlserver://…", tables: {gl_entries: dbo.GL}}
```

> **Parameters and effect.** `name` → catalog `litware_bank` (never renamed). `source_type`: key in `source_types.yml`. `mapping`: source columns to the contract. `release: dev`: dev only until promoted. `zones`: placement if not `project.zones`. `ingestion`: `lakeflow_connect` (with `connection:`), `direct` (with `direct:` settings, no credentials) or `external`. Optional: `entities`, `currency`, `metrics`, `conform`, `genie_instructions`, `benchmark_opt_in`, `alert_emails`.

**Step 3** · Laptop · data engineer

```bash
databricks bundle validate --strict -t <zone>_dev -p <zone>_dev
databricks bundle plan -t <zone>_dev -p <zone>_dev
databricks bundle plan -t <zone>_prod -p <zone>_prod
```

> **Parameters and effect.** Dev plan: one catalog, two schemas, one volume, one pipeline, one dashboard, a secret scope if `direct`. Prod plan: no change.

**Step 4** · GitHub · reviewer

Open the pull request. Review the test result and the plans in the job summary.

> **Parameters and effect.** The tests check the mapping, the ingestion settings and the absence of credentials.

**Step 5** · GitHub, laptop · CI, credential owner

Merge. CI deploys dev and runs the orchestrator. For a direct connection, store the credentials, then rerun:

```bash
databricks secrets put-secret fp_<client> username -p <zone>_dev
databricks secrets put-secret fp_<client> password -p <zone>_dev
databricks bundle run fp_orchestrator -t <zone>_dev -p <zone>_dev
```

> **Parameters and effect.** The secret scope exists only after the first deploy, so the client's first ingest fails until the credentials are stored. Keys per connector: REST `api_token` or `client_id` + `client_secret`; JDBC and SFTP `username` + `password` (SFTP also `private_key`); Graph `client_id` + `client_secret`.

**Step 6** · Workspace · client delivery lead

UAT: the client group sees its dashboard, Genie space and rows; others see nothing.

> **Parameters and effect.** KPI differences are fixed through `metrics:` or the mapping (flow 6.4).

**Step 7** · Laptop, GitHub · data engineer, release manager

Delete `release: dev` from the entry, merge, publish a release, approve `<zone>_prod`. For a direct connection, store the prod credentials with `-p <zone>_prod` and run `databricks bundle run fp_orchestrator -t <zone>_prod -p <zone>_prod`.

> **Parameters and effect.** The prod plan shows the same resource set as dev, in the prod metastore.


Several clients can be prepared in parallel, one pull request each. They are released together with the next release.

**Impact of the flow**

| Target | Step | Created | Changed | Deleted | Data written |
|---|---|---|---|---|---|
| `<zone>_dev` | 5 · merge | catalog `<client>` with schemas `finance` and `support` (schema mode: schemas `<client>` and `<client>_support`); `landing` volume; pipeline; dashboard; Genie space (second deploy of the CI run); secret scope `fp_<client>` for `direct`; gateway and ingestion pipeline for `lakeflow_connect` | every platform job (task lists of the build, release and access jobs) | none | the client's tables, metric views and release tags; a registry row; `client_access` rows for the client's groups |
| `<zone>_prod` | 5 · merge | none | none | none | none |
| `<zone>_prod` | 7 · release | the same resource set as dev | every platform job | none | as in dev |

Other clients' resources and data are not changed.

---

### 6.3 Removal of a client

![Removal](docs/images/flow3_removal.png)

**Step 1** · Laptop · data engineer

Delete the client's entry from `config/clients.yml`.

> **Parameters and effect.** To pause instead, set `enabled: false`: compute and serving are removed, data and access are kept.

**Step 2** · Laptop, GitHub · reviewer

```bash
databricks bundle plan -t <zone>_prod -p <zone>_prod
```

> **Parameters and effect.** Dev plan deletes the client's catalog and all resources. Prod plan deletes pipeline, tasks, Genie space, dashboard, secret scope and grants, and **keeps** catalog, schemas, tables and volume.

**Step 3** · GitHub · CI, release manager

Merge, then publish a release and approve prod.

> **Parameters and effect.** The orchestrator removes the client's rows from `gov.sec.client_access`, so no person can read the retained data.

**Step 4** · Identity provider · identity team

Retire `fp-<client>-users` and any B2B guest group.

> **Parameters and effect.** Revokes workspace sign-in of the client's users.

**Step 5** · Laptop · data engineer

After the retention period, add under `decommission:`:

```yaml
- {client: <client>, zone: <zone>, env: prod, approved_by: "<name>", ticket: "<change>"}
```

> **Parameters and effect.** One entry per zone/env whose data may be deleted. The entry stays as the audit record.

**Step 6** · Laptop, GitHub · reviewer

```bash
databricks bundle plan -t <zone>_prod -p <zone>_prod
```

> **Parameters and effect.** The plan deletes that client's catalog and volume in that one target, nothing else.

**Step 7** · GitHub · release manager

Merge, publish a release, approve.

> **Parameters and effect.** Data is deleted only in the named zone/env.

**Impact of the flow**

| Target | Step | Created | Changed | Deleted | Retained |
|---|---|---|---|---|---|
| `<zone>_dev` | 3 · merge | none | every platform job (the client's tasks are removed) | the client's catalog or schemas with their tables, volume and files, pipeline, Genie space, dashboard, secret scope, ingestion resources | none |
| `<zone>_prod` | 3 · release | none | the client's catalog or schemas and volume (grants of the client groups revoked); every platform job | pipeline, Genie space, dashboard, secret scope, ingestion resources | catalog or schemas, tables, volume and files; nobody outside the duty identities can read them |
| `<zone>_prod` | 3 · orchestrator run | none | registry row set to `INACTIVE` | the client's `client_access` rows | the registry history |
| `<zone>_prod` | 7 · decommission | none | none | the client's catalog or schemas, tables, volume and files, in that one zone/env | the `decommission:` entry as the audit record |

To pause instead (`enabled: false`), only the pipeline, Genie space, dashboard and ingestion resources are deleted; data and access stay.

---

### 6.4 Enhancement to one client or to every client

![Enhancement](docs/images/flow4_enhancement.png)

**Step 1** · Laptop · data engineer

One client: edit its entry or mapping (table below). Every client: edit `src/pipelines/` or `src/metric_views/<view>.yml`.

> **Parameters and effect.** Shared code changes every client in every zone; client entries change one client.

**Step 2** · Laptop · data engineer

A new table: declare it in `config/release.yml` in the same pull request.

> **Parameters and effect.** Undeclared tables fail CI; a declared `client_rls` table needs exactly one client column.

**Step 3** · Laptop · data engineer

```bash
databricks bundle validate --strict -t <zone>_dev -p <zone>_dev
databricks bundle plan -t <zone>_dev -p <zone>_dev
```

> **Parameters and effect.** Confirms the scope of the change before review.

**Step 4** · GitHub · reviewer

Open the pull request; review tests and plans.

**Step 5** · GitHub · CI

Merge: dev deploy and orchestrator run.

**Step 6** · Workspace · delivery lead

Verify the changed KPIs in dev, for example `SELECT MEASURE(opex) FROM <client>.finance.finance_pnl`.

**Step 7** · GitHub · release manager

Publish a release and approve prod. For an urgent fix: branch from the release tag, open a pull request, publish a release from the branch, then merge it back to `main`.

> **Parameters and effect.** The hotfix runs the same tests and plans.


| Change for one client | Edit in `clients.yml` or `config/` | Effect in `bundle plan` |
|---|---|---|
| Column mapping | `config/mappings/<client>.yml` | that client's pipeline configuration |
| Custom transformation | `conform: {<entity>: custom/<client>_<entity>.py}` plus the module | that client's pipeline libraries |
| KPI logic | `metrics: {finance_pnl: {measures: [{name: opex, expr: "…"}]}}` | that client's release task and the configuration hash of its build task; same name replaces, new name adds |
| Genie behaviour | `genie_instructions:` | that client's Genie space |
| Entities, currency | `entities:`, `currency:` | that client's pipeline and register task |
| Ingestion | `ingestion:`, `connection:` or `direct:` | that client's ingestion resources |

**Impact of the flow**

| Change | Created | Changed | Deleted | Data recomputed by the next orchestrator run |
|---|---|---|---|---|
| One client's entry or mapping | none, unless the change adds an entity or an ingestion resource | only that client's resources, as listed in the table above | an ingestion resource or entity removed from the entry | that client's silver tables or metric views |
| Shared code (`src/pipelines/`, `src/metric_views/`) | none | every client's pipeline or release task, in every zone | none | every client's affected tables or metric views |
| New released table (`release.yml`) | the table, at the next pipeline update | the release tasks | none | the table's release tags |

Prod changes only when a release is approved; until then it keeps running the previous version.

---

### 6.5 Move a client to another tenant or cloud

Example: from `azure_tfo` to `azure_cio`, because the client now requires Entra B2B guest access. Deploys never copy data: the client is rebuilt in the new zone from its own sources.

![Move a client to another tenant](docs/images/flow5_move_tenant.png)

**Step 1** · All · platform team

The target zone is live (flow 6.1, steps 1 to 5).

**Step 2** · Identity provider, account console · identity and platform teams

Create the client's groups in the new zone (B2B guest group for `azure_cio`). Create a Lakeflow Connect connection, or allow serverless egress for a direct connection, in the new metastore.

> **Parameters and effect.** Connections, groups and secret scopes are per metastore.

**Step 3** · Laptop · data engineer

Set `zones: [azure_tfo, azure_cio]` on the client.

> **Parameters and effect.** Both zones now contain the client.

**Step 4** · Laptop, GitHub · data engineer, release manager

Plan both zones (`plan -t azure_cio_dev`, `plan -t azure_tfo_prod`), merge, publish a release, approve `azure_cio_prod`. Store credentials in the new zone and run `databricks bundle run fp_orchestrator -t azure_cio_prod -p azure_cio_prod`.

> **Parameters and effect.** The old zone's plan shows no change.

**Step 5** · Workspace · delivery lead

Reconcile: the same `MEASURE()` queries return the same values in both zones for the same period.

> **Parameters and effect.** If the source no longer holds history, a one-time historical transfer is agreed separately; the template does not copy data.

**Step 6** · Laptop, GitHub · data engineer

Point users and the Finance Pulse app to the new workspace. Set `zones: [azure_cio]`; merge and release.

> **Parameters and effect.** Old zone prod: compute, serving and access removed, data **retained**.

**Step 7** · Laptop, GitHub · data engineer, approver

`decommission:` entry for `zone: azure_tfo, env: prod`, then release.

> **Parameters and effect.** Deletes the old copy only.

**Impact of the flow** (old zone `azure_tfo`, new zone `azure_cio`)

| Target | Step | Created | Changed | Deleted | Retained |
|---|---|---|---|---|---|
| `azure_cio_dev`, `azure_cio_prod` | 3–4 | the client's full resource set (catalog `<client>` with schemas `finance` and `support` (schema mode: schemas `<client>` and `<client>_support`), volume, pipeline, Genie space, dashboard, ingestion resources); the platform objects if the zone is new | platform jobs | none | none |
| `azure_tfo_dev`, `azure_tfo_prod` | 3–4 | none | none | none | everything; the client keeps running in the old zone |
| `azure_tfo_dev` | 6 · cut-over | none | platform jobs | the client's full resource set and its dev data | none |
| `azure_tfo_prod` | 6 · cut-over | none | the client's catalog or schemas (grants revoked); platform jobs; `client_access` rows deleted by the orchestrator | pipeline, Genie space, dashboard, ingestion resources | catalog or schemas, tables, volume and files |
| `azure_tfo_prod` | 7 · decommission | none | none | the retained catalog or schemas, tables and volume | none |

Data is never copied: the new zone builds the client from its sources.

---

### 6.6 Deploy a client in its own tenant or cloud

Used when a contract requires the client's own Databricks account. The solution is identical; only the zone values differ.

![Deploy in a client tenant](docs/images/flow6_client_tenant.png)

**Step 1** · Client's account console · client admin, with the platform team

In the client's account: workspaces and metastores for dev and prod, storage, SQL warehouse, governed tags, governance groups and five service principals as in section 5. Share each `deploy_sp` OAuth secret with the Accenture repository admin.

> **Parameters and effect.** The client owns the account and the data; Accenture deploys only through the identities the client grants.

**Step 2** · Laptop · platform team

Copy the `client_example` block in `config/environments.yml` to a new key, for example `client_litware`, and fill every value.

> **Parameters and effect.** `cloud` (`gcp`, `azure`, `aws`) selects the storage scheme; `tenant` labels the client; `groups_managed_by` follows the client's identity provider.

**Step 3** · Laptop · platform team

Add two targets to `databricks.yml`:

```yaml
client_litware_dev: {variables: {zone: client_litware, env: dev}}
client_litware_prod: {mode: production, variables: {zone: client_litware, env: prod, protect_data: "true", pause_schedule: UNPAUSED}}
```

Then `databricks bundle validate --strict -t client_litware_dev -p client_litware_dev`.

> **Parameters and effect.** `mode: production` and `protect_data` protect the client's prod data; `pause_schedule: UNPAUSED` starts the daily build.

**Step 4** · GitHub · repository admin

Environments `client_litware_dev`, `…_dev_plan`, `…_prod`, `…_prod_plan` with the client's `deploy_sp` secrets; reviewers on prod; add `client_litware` to `FP_ZONES`.

> **Parameters and effect.** No credential is shared with other zones.

**Step 5** · Laptop · data engineer

Add the client with `zones: [client_litware]` and `release: dev` (flow 6.2, step 2).

**Step 6** · GitHub, laptop · CI, operators

Merge; CI deploys dev (its first orchestrator step fails until governance exists). Then set up governance, store any direct-connection credentials, build, and run UAT:

```bash
databricks bundle run fp_governance_setup -t client_litware_dev -p client_litware_dev
databricks secrets put-secret fp_<client> <key> -p client_litware_dev
databricks bundle run fp_orchestrator -t client_litware_dev -p client_litware_dev
```

**Step 7** · GitHub, laptop · release manager

Publish a release, approve `client_litware_prod`, run `fp_governance_setup` once on prod, then remove `release: dev` (flow 6.2, step 7).

**Impact of the flow**

| Target | Step | Created | Changed | Deleted |
|---|---|---|---|---|
| `client_litware_dev` | 5–6 | the platform objects and governance objects of the zone (as in flow 6.1); the client's catalog `<client>` with schemas `finance` and `support` (schema mode: schemas `<client>` and `<client>_support`), volume, pipeline, Genie space, dashboard and ingestion resources | none | none |
| `client_litware_prod` | 7 | the same, in the client's prod metastore | none | none |
| Every other zone | all | none | none | none |

All resources and data live in the client's account. Two zones may share one catalog in schema mode when each sets its own `platform_schema` and `governance_schema`.

---

### 6.7 Migrate a current deployment to the client's tenant

Used when a client served from an Accenture zone moves to its own account. It combines flows 6.6 and 6.5.

![Migration to a client tenant](docs/images/flow7_migration.png)

**Step 1** · All · client admin, platform team

Prepare the client-owned zone (flow 6.6, steps 1 to 4) without placing the client yet.

**Step 2** · Client network, account console · client and platform teams

Make the client's sources reachable from the client account: a Lakeflow Connect connection in the client's metastore, or serverless egress for a direct connection.

> **Parameters and effect.** The new zone reads the client's sources directly, not the Accenture copy.

**Step 3** · Laptop · data engineer

Set `zones: [azure_tfo, client_litware]` on the client.

**Step 4** · Laptop, GitHub · data engineer, release manager

Plan both targets, merge, release, approve `client_litware_prod`. Run `fp_governance_setup` once, store credentials, run `fp_orchestrator` in the client zone.

> **Parameters and effect.** The Accenture zone's plan shows no change.

**Step 5** · Workspace · delivery lead

Reconcile KPIs between the two zones. Reload history from the source where it is available; otherwise agree a one-time transfer with the client.

> **Parameters and effect.** The template never copies data between accounts.

**Step 6** · Laptop, GitHub · data engineer

Move users and the app to the client workspace. Set `zones: [client_litware]`; merge and release.

> **Parameters and effect.** The Accenture zone keeps the data with no access.

**Step 7** · Laptop, GitHub · approver

`decommission:` entry for `zone: azure_tfo, env: prod`, then release.

> **Parameters and effect.** Deletes the Accenture copy after the agreed retention.

**Impact of the flow** (old zone `azure_tfo`, client zone `client_litware`)

| Target | Step | Created | Changed | Deleted | Retained |
|---|---|---|---|---|---|
| `client_litware_dev`, `client_litware_prod` | 3–4 | the client's full resource set; platform and governance objects of the zone at its first deploy | platform jobs | none | none |
| `azure_tfo_*` | 3–4 | none | none | none | everything |
| `azure_tfo_dev` | 6 · cut-over | none | platform jobs | the client's resources and dev data | none |
| `azure_tfo_prod` | 6 · cut-over | none | the client's catalog or schemas (grants revoked), platform jobs, `client_access` rows | pipeline, Genie space, dashboard, ingestion resources | catalog or schemas, tables, volume and files |
| `azure_tfo_prod` | 7 · decommission | none | none | the Accenture copy of the client's data | none |

The other clients of `azure_tfo` are not changed.

---

### 6.8 Other operations

**Time-boxed support access**

```bash
databricks bundle run fp_support_access -t <zone>_prod -p <zone>_prod \
  --params action=grant,ticket_id=INC-1234,client=<client>,user_name=<engineer email>,hours=24
databricks bundle run fp_support_access -t <zone>_prod -p <zone>_prod --params action=revoke,ticket_id=INC-1234
```

`action`: `grant` or `revoke`. `ticket_id`: the change or incident record. `client`: catalog name. `user_name`: the engineer's email. `hours`: at most 72. Support tables go in `<client>.support` and are named after the ticket, for example `inc_1234_analysis`. Revocation, expiry and the hourly safety net drop them.

**Rebuild one client**

```bash
databricks bundle run cl_<client>_medallion -t <target> -p <target>
```

---

## 7. Release pipeline

![Release pipeline: feature branch to dev on merge, then prod per zone after approval](docs/images/release_pipeline.png)

<sub>Diagram source: [`docs/diagrams/release_pipeline.mmd`](docs/diagrams/release_pipeline.mmd)</sub>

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
