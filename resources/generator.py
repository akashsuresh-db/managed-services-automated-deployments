"""
Finance Pulse · portable resource generator.

Inputs (bundle variables set by the target):   zone (gcp_tfo | azure_tfo | azure_cio | aws_tfo | client_example)
                                                env  (dev | prod)
                                                mock (true = map onto the FEVM test workspaces)

It reads three config files and emits the full artefact set for every client PLACED in
this zone/env:

    config/environments.yml  where the zone/env lives (host, metastore, storage, groups)
    config/clients.yml       which clients exist, where each is placed, how each ingests
    config/source_types.yml  ingestion pattern registry

    per client:  catalog (= client name)  ->  schema `finance`  ->  landing volume
                 -> SDP pipeline (bronze/silver/gold) -> Genie space -> AI/BI dashboard
                 -> a 3-task lane in a common build job
    platform:    catalog finance_pulse_platform.control + orchestrator job

Nothing here is cloud specific: storage URIs, groups, warehouse and host come from
environments.yml, compute is serverless. Porting the solution = deploying another target.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import yaml
from databricks.bundles.catalogs import Catalog
from databricks.bundles.core import Bundle, Resources, Variable, variables
from databricks.bundles.dashboards import Dashboard
from databricks.bundles.genie_spaces import GenieSpace
from databricks.bundles.jobs import Job
from databricks.bundles.pipelines import Pipeline
from databricks.bundles.schemas import Schema
from databricks.bundles.volumes import Volume

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / "config"
PIPELINE_ROOT = "src/pipelines"
ALL_ENTITIES = ("gl_entries", "ap_invoices")
INGESTION_MODES = ("simulate", "lakeflow_connect", "api_pull")
PLATFORM_KEY = "platform_control"


@variables
class V:
    zone: Variable[str]
    env: Variable[str]
    mock: Variable[str]
    simulate_sources: Variable[str]
    apply_client_grants: Variable[str]
    protect_data: Variable[str]
    job_shard_size: Variable[str]
    alert_emails: Variable[str]
    pause_schedule: Variable[str]
    genie_mode: Variable[str]


# ───────────────────────────── config loading ─────────────────────────────


def slug(name: str) -> str:
    """'Contoso Manufacturing' -> 'contoso_manufacturing' (a valid UC catalog name)."""
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return s if s and s[0].isalpha() else f"c_{s}"


def load_project() -> dict:
    return yaml.safe_load((CONFIG / "clients.yml").read_text())["project"]


def load_environments() -> dict:
    return yaml.safe_load((CONFIG / "environments.yml").read_text())


def load_source_types() -> dict:
    return yaml.safe_load((CONFIG / "source_types.yml").read_text())


def load_clients() -> list[dict]:
    """Merge defaults into each client entry, derive its catalog name, validate it."""
    doc = yaml.safe_load((CONFIG / "clients.yml").read_text())
    registry = load_source_types()
    zones = load_environments()["zones"]
    project_zones = doc["project"]["zones"]
    defaults = doc.get("defaults", {})
    seen: set[str] = set()
    clients = []
    for raw in doc["clients"]:
        c = {**defaults, **raw}
        key = c.get("catalog") or slug(c["name"])
        assert re.fullmatch(r"[a-z][a-z0-9_]{1,62}", key), f"bad catalog name {key!r}"
        assert key not in seen, f"two clients resolve to catalog {key}"
        seen.add(key)
        c["key"] = key
        c["zones"] = list(c.get("zones") or project_zones)
        unknown = set(c["zones"]) - set(zones)
        assert not unknown, f"{key}: unknown zone(s) {sorted(unknown)}"
        assert c["release"] in ("dev", "prod"), f"{key}: release must be dev or prod"
        assert c["source_type"] in registry, f"{key}: unknown source_type {c['source_type']}"
        assert set(c["entities"]) <= set(ALL_ENTITIES), f"{key}: unknown entity"
        st = registry[c["source_type"]]
        c.setdefault("ingestion", st["default_ingestion"])
        assert c["ingestion"] in INGESTION_MODES, f"{key}: bad ingestion {c['ingestion']}"
        conform = c.get("conform") or {}
        c["conform"] = conform if isinstance(conform, dict) else {}
        c["mapping_doc"] = yaml.safe_load((CONFIG / "mappings" / c["mapping"]).read_text())
        clients.append(c)
    return clients


def placed_in(c: dict, zone: str, env: str) -> bool:
    """Is client c deployed to zone/env? (placement + staged release)."""
    return zone in c["zones"] and (env == "dev" or c["release"] == "prod")


def config_hash(c: dict) -> str:
    """Fingerprint of everything that defines a client; stored in the control table."""
    body = {k: v for k, v in c.items() if k not in ("zones",)}
    return hashlib.sha1(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()[:12]


def _id(*parts: str) -> str:
    return hashlib.md5("|".join(parts).encode()).hexdigest()


# ───────────────────────────── landing zone ─────────────────────────────


@dataclass(frozen=True)
class Landing:
    """Everything environment-specific, resolved from environments.yml for one target."""

    zone: str
    cloud: str
    tenant: str
    env: str
    mock: bool
    host: str
    warehouse_id: str
    topology: str
    group_template: str
    b2b_group_template: str | None
    storage_root: str | None
    mock_catalog: str | None
    namespace: str
    platform_catalog: str
    platform_schema: str
    client_schema: str

    @property
    def isolation_unit(self) -> str:
        return "schema" if self.mock else "catalog"

    def catalog_name(self, key: str) -> str:
        """Client catalog: the bare client name. Suffix only if dev+prod share a metastore."""
        return f"{key}_dev" if self.topology == "shared" and self.env == "dev" else key

    def groups(self, key: str) -> list[str]:
        g = [self.group_template.format(client=key)]
        if self.b2b_group_template:
            g.append(self.b2b_group_template.format(client=key))
        return g


def landing(bundle: Bundle) -> Landing:
    envs = load_environments()
    zone, env = bundle.resolve_variable(V.zone), bundle.resolve_variable(V.env)
    mock = bundle.resolve_variable(V.mock) == "true"
    assert zone in envs["zones"], f"unknown zone {zone}"
    z = envs["zones"][zone]
    e = z["envs"][env]
    plat = envs["platform"]
    m = envs["mock"]["envs"][env] if mock else {}
    ns = envs["mock"]["namespace"][zone] if mock else ""
    lz = Landing(
        zone=zone, cloud=z["cloud"], tenant=z["tenant"], env=env, mock=mock,
        host=(m or e)["host"], warehouse_id=(m or e)["warehouse_id"],
        topology=z["metastore_topology"],
        group_template=z["group_template"],
        b2b_group_template=z.get("b2b_group_template") if z.get("b2b") else None,
        storage_root=None if mock else e.get("storage_root"),
        mock_catalog=m.get("catalog"),
        namespace=ns,
        platform_catalog=plat["catalog"] + ("_dev" if z["metastore_topology"] == "shared" and env == "dev" else ""),
        platform_schema=plat["schema"],
        client_schema=plat["client_schema"],
    )
    if not mock:
        missing = [k for k, v in {**e, "host": lz.host}.items() if isinstance(v, str) and "<" in v]
        assert not missing, (f"zone {zone}/{env} is not configured yet: fill {missing} in "
                             f"config/environments.yml (or deploy with --var mock=true)")
    return lz


@lru_cache(maxsize=1)
def _workspace():
    from databricks.sdk import WorkspaceClient  # auth is passed in by the bundle CLI
    return WorkspaceClient()


def guard_host(lz: Landing) -> None:
    """Refuse to deploy a zone/env's configuration into any other workspace."""
    try:
        actual = _workspace().config.host.rstrip("/")
    except Exception:  # offline unit tests
        return
    assert actual == lz.host.rstrip("/"), (
        f"target {lz.zone}/{lz.env}{' (mock)' if lz.mock else ''} must deploy to {lz.host}, "
        f"but the CLI is authenticated to {actual}. Use scripts/deploy.py or the right profile.")


def load_decommissions() -> set[tuple[str, str, str]]:
    """Explicit approvals to delete a client's DATA in one zone/env (clients.yml decommission)."""
    doc = yaml.safe_load((CONFIG / "clients.yml").read_text())
    return {(d["client"], d["zone"], d["env"]) for d in doc.get("decommission") or []}


def existing_clients(lz: Landing) -> dict[str, dict]:
    """Client data containers already deployed in this zone/env, found by their fp_ tags."""
    w = _workspace()
    found = (w.catalogs.list() if lz.isolation_unit == "catalog"
             else w.schemas.list(catalog_name=lz.mock_catalog))
    out = {}
    for obj in found:
        props = obj.properties or {}
        if props.get("fp_client") and props.get("fp_zone") == lz.zone and props.get("fp_env") == lz.env:
            out[props["fp_client"]] = props
    return out


# ───────────────────────────── naming ─────────────────────────────


class ClientNames:
    """Every object name for one client in one landing zone."""

    def __init__(self, c: dict, lz: Landing):
        self.key = c["key"]
        self.rkey = f"cl_{self.key}"                      # bundle resource key prefix
        self.label = f"{lz.namespace}{self.key}"          # human-facing object names
        if lz.isolation_unit == "catalog":                # customer zones: catalog = client
            self.catalog_literal = lz.catalog_name(self.key)
            self.catalog = f"${{resources.catalogs.{self.rkey}.name}}"
            self.schema_literal = lz.client_schema
        else:                                             # FEVM mock: schema = client
            self.catalog_literal = self.catalog = lz.mock_catalog
            self.schema_literal = f"{lz.namespace}{self.key}"
        self.schema = f"${{resources.schemas.{self.rkey}.name}}"
        self.landing = f"/Volumes/{self.catalog}/{self.schema}/landing"


def platform_names(lz: Landing) -> tuple[str, str]:
    if lz.isolation_unit == "catalog":
        return lz.platform_catalog, lz.platform_schema
    return lz.mock_catalog, f"{lz.namespace}{lz.platform_catalog}"


GENIE_TABLES = ("gold_kpi_monthly", "gold_pnl_monthly", "gold_ap_aging", "silver_gl_entries")


def gold_built(bundle: Bundle, n: ClientNames) -> bool:
    """
    True when the client's gold tables exist. A Genie space can only be created over
    existing tables, so a NEW client gets its Genie space on the first deploy after its
    first build (CI: deploy -> run -> deploy). var.genie_mode: auto | always | never.
    """
    mode = bundle.resolve_variable(V.genie_mode)
    if mode in ("always", "never"):
        return mode == "always"
    try:
        w = _workspace()
        return all(w.tables.exists(f"{n.catalog_literal}.{n.schema_literal}.{t}").table_exists
                   for t in GENIE_TABLES)
    except Exception:  # offline validate, missing grants: skip Genie this deploy
        return False


# ───────────────────────────── per-client builders ─────────────────────────


def client_resources(c: dict, bundle: Bundle, lz: Landing, sources: dict) -> tuple[Resources, list[dict]]:
    r = Resources()
    n = ClientNames(c, lz)
    grants_on = bundle.resolve_variable(V.apply_client_grants) == "true"
    protect = bundle.resolve_variable(V.protect_data) == "true"
    groups = lz.groups(n.key)
    life = {"lifecycle": {"prevent_destroy": True}} if protect else {}
    tags = {"fp_client": n.key, "fp_source_type": c["source_type"],
            "fp_zone": lz.zone, "fp_cloud": lz.cloud, "fp_tenant": lz.tenant, "fp_env": lz.env}

    # 1 · Data containers: catalog (customer zones) / schema (mock) + landing volume.
    #     Kept while a client is paused (enabled: false); destroyed only on offboarding.
    storage_root = lz.storage_root.format(client=n.key) if lz.storage_root else None
    if lz.isolation_unit == "catalog":
        r.add_catalog(n.rkey, Catalog.from_dict({
            "name": n.catalog_literal,
            "comment": f"Finance Pulse client · {c['name']} · {lz.zone}/{lz.env}",
            "properties": tags,
            **({"storage_root": storage_root} if storage_root else {}),
            **({"grants": [{"principal": g, "privileges": ["USE_CATALOG"]} for g in groups]}
               if grants_on else {}),
            **life,
        }))
    r.add_schema(n.rkey, Schema.from_dict({
        "catalog_name": n.catalog,
        "name": n.schema_literal,
        "comment": f"Finance Pulse client · {c['name']} · source {c['source_type']}",
        "properties": tags,
        **({"grants": [{"principal": g, "privileges": ["USE_SCHEMA", "SELECT", "EXECUTE"]}
                       for g in groups]} if grants_on else {}),
        **life,
    }))
    r.add_volume(f"{n.rkey}_landing", Volume.from_dict({
        "catalog_name": n.catalog, "schema_name": n.schema, "name": "landing",
        "volume_type": "MANAGED",
        "comment": f"Raw landing zone for {c['name']} ({c['source_type']})",
        **life,
    }))
    if not c.get("enabled", True):
        return r, []  # paused: data kept, compute + serving removed

    # 2 · Optional Lakeflow Connect ingestion (connections are per metastore).
    ingestion = "simulate" if bundle.resolve_variable(V.simulate_sources) == "true" else c["ingestion"]
    lfc_pipeline_key = None
    conn = c.get("connection")
    if ingestion == "lakeflow_connect" and conn and c["source_type"] == "sql_server":
        gw = f"{n.rkey}_lfc_gateway"
        r.add_pipeline(gw, Pipeline.from_dict({
            "name": f"fp_{n.label}_lfc_gateway",
            "catalog": n.catalog, "schema": n.schema, "tags": tags,
            "gateway_definition": {
                "connection_name": conn["name"],
                "gateway_storage_catalog": n.catalog,
                "gateway_storage_schema": n.schema,
                "gateway_storage_name": f"fp_{n.key}_gateway",
            },
        }))
        lfc_pipeline_key = f"{n.rkey}_lfc_ingest"
        r.add_pipeline(lfc_pipeline_key, Pipeline.from_dict({
            "name": f"fp_{n.label}_lfc_ingest",
            "catalog": n.catalog, "schema": n.schema, "tags": tags,
            "ingestion_definition": {
                "ingestion_gateway_id": f"${{resources.pipelines.{gw}.id}}",
                "objects": [{"table": {
                    "source_catalog": conn["source_catalog"],
                    "source_schema": conn["source_schema"],
                    "source_table": conn["tables"][e],
                    "destination_catalog": n.catalog,
                    "destination_schema": n.schema,
                    "destination_table": f"lfc_{e}",
                }} for e in c["entities"]],
            },
        }))
    elif ingestion == "lakeflow_connect" and not conn:
        ingestion = "external"  # files arrive in landing via a connector / storage sync

    # 3 · Medallion pipeline: source-specific bronze + mapping/custom silver + COMMON gold.
    st = sources[c["source_type"]]
    custom = c["conform"]
    libraries = [st["bronze_module"], "silver/conform_mapping.py",
                 *sorted({f"silver/{m}" for m in custom.values()}), "gold/gold_kpis.py"]
    mapping = {e: c["mapping_doc"][e] for e in c["entities"] if e in c["mapping_doc"]}
    pipeline_key = f"{n.rkey}_medallion"
    r.add_pipeline(pipeline_key, Pipeline.from_dict({
        "name": f"fp_{n.label}_medallion",
        "catalog": n.catalog,
        "schema": n.schema,
        "serverless": True,
        "photon": True,
        "channel": "CURRENT",
        "root_path": PIPELINE_ROOT,
        "libraries": [{"file": {"path": f"{PIPELINE_ROOT}/{lib}"}} for lib in libraries],
        "tags": tags,
        "configuration": {
            "fp.client_id": n.key,
            "fp.client_name": c["name"],
            "fp.source_type": c["source_type"],
            "fp.ingestion": ingestion,
            "fp.landing_path": n.landing,
            "fp.landing_format": st["landing_format"],
            "fp.reader_options": json.dumps(st.get("reader_options", {})),
            "fp.entities": ",".join(c["entities"]),
            "fp.custom_entities": ",".join(sorted(custom)),
            "fp.currency": c["currency"],
            "fp.mapping": json.dumps(mapping),
        },
        **({"notifications": [{"email_recipients": c["alert_emails"],
                               "alerts": ["on-update-failure", "on-update-fatal-failure"]}]}
           if c.get("alert_emails") else {}),
    }))

    # 4 · Genie space per client (own instructions, tuning and feedback).
    genie_key = f"{n.rkey}_genie"
    genie_on = bool(c.get("genie")) and gold_built(bundle, n)
    if genie_on:
        r.add_genie_space(genie_key, GenieSpace.from_dict({
            "title": f"Finance Pulse · {c['name']}",
            "description": f"Finance KPIs for {c['name']} only. Data: {n.catalog_literal}.{n.schema_literal}.",
            "warehouse_id": lz.warehouse_id,
            "serialized_space": json.dumps(genie_space_body(c, n)),
            **({"permissions": [{"level": "CAN_RUN", "group_name": g} for g in groups]} if grants_on else {}),
        }))

    # 5 · AI/BI dashboard per client (one template, client catalog/schema injected).
    dash_key = f"{n.rkey}_dashboard"
    if c.get("dashboard"):
        r.add_dashboard(dash_key, Dashboard.from_dict({
            "display_name": f"Finance Pulse · {c['name']}",
            "file_path": "src/dashboards/client_kpis.lvdash.json",
            "warehouse_id": lz.warehouse_id,
            "dataset_catalog": n.catalog,
            "dataset_schema": n.schema,
            **({"permissions": [{"level": "CAN_READ", "group_name": g} for g in groups]} if grants_on else {}),
        }))

    # 6 · The client's lane in the common job: register -> ingest -> build.
    pcat, _ = platform_names(lz)
    register = {
        "task_key": f"register_{n.key}",
        "notebook_task": {
            "notebook_path": "src/notebooks/register_client.py",
            "base_parameters": {
                "client_id": n.key, "client_name": c["name"],
                "catalog": n.catalog, "schema": n.schema,
                "common_catalog": pcat, "common_schema": f"${{resources.schemas.{PLATFORM_KEY}.name}}",
                "source_type": c["source_type"], "ingestion": ingestion,
                "group_name": groups[0], "b2b_group": groups[1] if len(groups) > 1 else "",
                "entities": ",".join(c["entities"]),
                "currency": c["currency"], "benchmark_opt_in": str(c["benchmark_opt_in"]).lower(),
                "pipeline_id": f"${{resources.pipelines.{pipeline_key}.id}}",
                "genie_space_id": f"${{resources.genie_spaces.{genie_key}.id}}" if genie_on else "",
                "dashboard_id": f"${{resources.dashboards.{dash_key}.id}}" if c.get("dashboard") else "",
                "landing_path": n.landing, "config_hash": config_hash(c),
                "zone": lz.zone, "cloud": lz.cloud, "tenant": lz.tenant, "env": lz.env,
                "release": c["release"],
            },
        },
    }
    ingest = {"task_key": f"ingest_{n.key}", "depends_on": [{"task_key": register["task_key"]}]}
    if ingestion == "simulate":
        ingest["notebook_task"] = {
            "notebook_path": "src/notebooks/simulate_source.py",
            "base_parameters": {"client_id": n.key, "source_type": c["source_type"],
                                "landing_path": n.landing, "entities": ",".join(c["entities"]),
                                "currency": c["currency"]},
        }
    elif ingestion == "api_pull":
        ingest["notebook_task"] = {
            "notebook_path": "src/notebooks/ingest_rest_api.py",
            "base_parameters": {"client_id": n.key, "landing_path": n.landing,
                                "entities": ",".join(c["entities"]),
                                "secret_scope": f"fp_{n.key}", "base_url": c.get("api_base_url", "")},
        }
    elif lfc_pipeline_key:
        ingest["pipeline_task"] = {"pipeline_id": f"${{resources.pipelines.{lfc_pipeline_key}.id}}"}
    else:
        ingest = None
    build = {
        "task_key": f"build_{n.key}",
        "depends_on": [{"task_key": (ingest or register)["task_key"]}],
        "pipeline_task": {"pipeline_id": f"${{resources.pipelines.{pipeline_key}.id}}"},
    }
    return r, [t for t in (register, ingest, build) if t]


def genie_space_body(c: dict, n: ClientNames) -> dict:
    fq = lambda t: f"{n.catalog_literal}.{n.schema_literal}.{t}"  # noqa: E731
    tables = {
        "gold_kpi_monthly": "Monthly KPI summary: revenue, margins, opex ratio and AP payment KPIs.",
        "gold_pnl_monthly": "Monthly profit and loss by legal entity: revenue, COGS, opex, net income.",
        "gold_ap_aging": "Open accounts-payable balances by ageing bucket as of the build date.",
        "silver_gl_entries": "Conformed general-ledger lines; use only for drill-down below KPI level.",
    }
    instructions = [
        "## PURPOSE\n",
        f"- Answer finance and accounting questions for {c['name']} only.\n",
        f"- Amounts are in {c['currency']}. Fiscal period is a calendar month stored as 'yyyy-MM'.\n",
        "## DEFINITIONS\n",
        "- Gross margin % = gross_margin / revenue. Net margin % = net_income / revenue.\n",
        "- Opex ratio = opex / revenue. Overdue AP = open invoices past due_date.\n",
        "- Prefer gold_* tables; use silver_gl_entries only for line-level drill-down.\n",
        *[f"- {line}\n" for line in c.get("genie_instructions", [])],
    ]
    return {
        "version": 2,
        "config": {"sample_questions": [
            {"id": _id(n.key, q), "question": [q]} for q in sorted([
                "What was revenue and gross margin % by month this year?",
                "Which legal entity had the highest opex ratio last quarter?",
                "How much accounts payable is more than 60 days overdue?",
            ])]},
        "data_sources": {"tables": [
            {"identifier": fq(t), "description": [d]} for t, d in sorted(tables.items())
        ]},
        "instructions": {"text_instructions": [{"id": _id(n.key, "instr"), "content": instructions}]},
    }


# ───────────────────────────── platform ─────────────────────────────


def platform_resources(active: list[dict], lanes: dict[str, list[dict]], bundle: Bundle, lz: Landing) -> Resources:
    r = Resources()
    pcat, psch = platform_names(lz)
    protect = bundle.resolve_variable(V.protect_data) == "true"
    life = {"lifecycle": {"prevent_destroy": True}} if protect else {}
    if lz.isolation_unit == "catalog":
        r.add_catalog(PLATFORM_KEY, Catalog.from_dict({
            "name": pcat,
            "comment": f"Finance Pulse platform · {lz.zone}/{lz.env}",
            **({"storage_root": lz.storage_root.format(client="_platform")} if lz.storage_root else {}),
            **life,
        }))
        pcat_ref = f"${{resources.catalogs.{PLATFORM_KEY}.name}}"
    else:
        pcat_ref = pcat
    r.add_schema(PLATFORM_KEY, Schema.from_dict({
        "catalog_name": pcat_ref,
        "name": psch,
        "comment": "Finance Pulse platform: client control table, run log, approved cross-client aggregates",
        "properties": {"fp_zone": lz.zone, "fp_cloud": lz.cloud, "fp_tenant": lz.tenant, "fp_env": lz.env},
        **life,
    }))

    shard = int(bundle.resolve_variable(V.job_shard_size))
    emails = [e for e in bundle.resolve_variable(V.alert_emails).split(",") if e]
    notify = {"email_notifications": {"on_failure": emails}} if emails else {}
    keys = [c["key"] for c in active]
    shards = [keys[i:i + shard] for i in range(0, len(keys), shard)]  # none if no active clients
    pfx = f"fp_{lz.namespace}"

    shard_keys = []
    for i, shard_ids in enumerate(shards, start=1):
        key = f"fp_build_shard_{i:02d}"
        shard_keys.append(key)
        tasks = [t for k in shard_ids for t in lanes[k]]
        r.add_job(key, Job.from_dict({
            "name": f"{pfx}build_shard_{i:02d}",
            "description": f"Finance Pulse common build · {lz.zone}/{lz.env} · {', '.join(shard_ids)}",
            "max_concurrent_runs": 1,
            "tags": {"fp_component": "build", "fp_shard": str(i), "fp_zone": lz.zone, "fp_env": lz.env},
            "tasks": tasks,
            **notify,
        }))

    common = {"common_catalog": pcat, "common_schema": f"${{resources.schemas.{PLATFORM_KEY}.name}}"}
    r.add_job("fp_orchestrator", Job.from_dict({
        "name": f"{pfx}orchestrator",
        "description": f"Finance Pulse daily run ({lz.zone}/{lz.env}): setup -> every client build -> isolation checks -> benchmarks",
        "max_concurrent_runs": 1,
        "tags": {"fp_component": "orchestrator", "fp_zone": lz.zone, "fp_cloud": lz.cloud,
                 "fp_tenant": lz.tenant, "fp_env": lz.env},
        "schedule": {"quartz_cron_expression": "0 0 4 * * ?", "timezone_id": "UTC",
                     "pause_status": bundle.resolve_variable(V.pause_schedule)},
        "tasks": [
            {"task_key": "platform_setup",
             "notebook_task": {"notebook_path": "src/notebooks/platform_setup.py",
                               "base_parameters": {**common, "active_clients": ",".join(keys)}}},
            *[{"task_key": f"run_{k}", "depends_on": [{"task_key": "platform_setup"}],
               "run_job_task": {"job_id": f"${{resources.jobs.{k}.id}}"}} for k in shard_keys],
            {"task_key": "isolation_checks", "run_if": "ALL_DONE",
             "depends_on": [{"task_key": f"run_{k}"} for k in shard_keys] or [{"task_key": "platform_setup"}],
             "notebook_task": {"notebook_path": "src/notebooks/isolation_checks.py",
                               "base_parameters": {**common, "grants_enforced":
                                                   bundle.resolve_variable(V.apply_client_grants)}}},
            {"task_key": "cross_client_benchmark", "depends_on": [{"task_key": "isolation_checks"}],
             "notebook_task": {"notebook_path": "src/notebooks/cross_client_benchmark.py",
                               "base_parameters": {**common, "min_clients": "3"}}},
        ],
        **notify,
    }))
    return r


# ───────────────────────────── entry point ─────────────────────────────


def load_resources(bundle: Bundle) -> Resources:
    lz = landing(bundle)
    guard_host(lz)
    sources = load_source_types()
    here = [c for c in load_clients() if placed_in(c, lz.zone, lz.env)]
    resources = Resources()
    lanes: dict[str, list[dict]] = {}
    for c in here:
        r, lane = client_resources(c, bundle, lz, sources)
        resources.add_resources(r)
        if lane:
            lanes[c["key"]] = lane
    # Data protection. prevent_destroy only guards resources that are still declared, so in
    # protected envs every client whose data already exists here but is no longer placed
    # here (removed, or moved to another cloud) keeps its catalog/schema/volume until
    # clients.yml carries an explicit `decommission` approval for this zone/env.
    if bundle.resolve_variable(V.protect_data) == "true":
        try:
            existing = existing_clients(lz)
        except Exception as e:  # never delete data on a deploy that cannot see the workspace
            raise AssertionError(f"protected deploy cannot list existing client data: {e}") from e
        approved = load_decommissions()
        placed = {c["key"] for c in here}
        for key, props in sorted(existing.items()):
            if key in placed or (key, lz.zone, lz.env) in approved:
                continue
            retained = {"key": key, "name": f"{key} (retained)", "enabled": False,
                        "source_type": props.get("fp_source_type", "unknown")}
            r, _ = client_resources(retained, bundle, lz, sources)
            resources.add_resources(r)
            print(f"retaining data of {key} in {lz.zone}/{lz.env} (no decommission approval)")
    active = [c for c in here if c["key"] in lanes]
    resources.add_resources(platform_resources(active, lanes, bundle, lz))
    return resources
