"""
Finance Pulse · portable resource generator.

The Databricks CLI runs this module itself during `databricks bundle validate | plan |
deploy` (python.resources in databricks.yml). Nobody runs it by hand.

Inputs (bundle variables set by the target):   zone (gcp_tfo | azure_tfo | azure_cio | aws_tfo | client_example)
                                                env  (dev | prod)

It reads four config files and emits the full artefact set for every client PLACED in
this zone/env:

    config/environments.yml  where the zone/env lives (host, metastore, storage, identities, groups)
    config/clients.yml       which clients exist, where each is placed, how each ingests
    config/source_types.yml  ingestion pattern registry
    config/release.yml       which tables are released, and how (Secure by Design)

    per client:  catalog (= client name) -> schemas `finance` + `support` -> landing volume
                 -> SDP pipeline (bronze, silver) -> gold metric views -> Genie space
                 -> AI/BI dashboard -> one lane in the common build job and one release task
                 -> grants for the client group(s) and the duty service principals
    platform:    finance_pulse_platform.control, orchestrator, access sync, governance
                 audit, support access, governance setup

Nothing here is cloud specific: storage URIs, groups, identities, warehouse and host come
from environments.yml, compute is serverless. Porting the solution = deploying another target.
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
from databricks.bundles.secret_scopes import SecretScope
from databricks.bundles.volumes import Volume

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / "config"
METRIC_VIEW_DIR = ROOT / "src" / "metric_views"
PIPELINE_ROOT = "src/pipelines"
ALL_ENTITIES = ("gl_entries", "ap_invoices")
INGESTION_MODES = ("lakeflow_connect", "direct", "external")
PLATFORM_KEY = "platform_control"
DUTIES = ("deploy_sp", "ingest_sp", "release_sp", "access_sp", "gov_sp")
ACCOUNT_HOSTS = {"aws": "https://accounts.cloud.databricks.com",
                 "azure": "https://accounts.azuredatabricks.net",
                 "gcp": "https://accounts.gcp.databricks.com"}


@variables
class V:
    zone: Variable[str]
    env: Variable[str]
    protect_data: Variable[str]
    job_shard_size: Variable[str]
    alert_emails: Variable[str]
    pause_schedule: Variable[str]
    genie_mode: Variable[str]
    access_policies: Variable[str]


# ───────────────────────────── config loading ─────────────────────────────


def slug(name: str) -> str:
    """'Contoso Manufacturing' -> 'contoso_manufacturing' (a valid UC catalog name)."""
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return s if s and s[0].isalpha() else f"c_{s}"


def _yaml(name: str) -> dict:
    return yaml.safe_load((CONFIG / name).read_text())


def load_project() -> dict:
    return _yaml("clients.yml")["project"]


def load_environments() -> dict:
    return _yaml("environments.yml")


def load_source_types() -> dict:
    return _yaml("source_types.yml")


def load_release() -> dict:
    return _yaml("release.yml")


def load_clients() -> list[dict]:
    """Merge defaults into each client entry, derive its catalog name, validate it."""
    doc = _yaml("clients.yml")
    registry = load_source_types()
    zones = load_environments()["zones"]
    project_zones = doc["project"]["zones"]
    defaults = doc.get("defaults", {})
    views = set(load_release()["metric_views"])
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
        if c["ingestion"] == "direct":
            assert st.get("direct_ingest"), f"{key}: source_type {c['source_type']} has no direct_ingest connector"
            c["direct"] = c.get("direct") or {}
            assert isinstance(c["direct"], dict), f"{key}: direct must be a mapping"
            missing = [k for k in st.get("direct_requires", []) if not c["direct"].get(k)]
            assert not missing, f"{key}: direct connection needs {missing}"
        conform = c.get("conform") or {}
        c["conform"] = conform if isinstance(conform, dict) else {}
        if c.get("groups") is not None:
            assert isinstance(c["groups"], list) and c["groups"] and all(isinstance(g, str) and g for g in c["groups"]), \
                f"{key}: groups must be a non-empty list of account groups (or user / service principal ids)"
        c["metrics"] = c.get("metrics") or {}
        assert set(c["metrics"]) <= views, f"{key}: unknown metric view(s) {sorted(set(c['metrics']) - views)}"
        c["mapping_doc"] = _yaml(f"mappings/{c['mapping']}")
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


# ───────────────────────────── gold metric views ─────────────────────────────


def metric_view_definition(name: str, overrides: dict | None, source_fq: str) -> dict:
    """
    Shared definition (src/metric_views/<name>.yml) + the client's overrides from
    clients.yml `metrics.<name>`: a measure or dimension with an existing name replaces
    it, a new name is added. Everything else stays common to all clients.
    """
    body = yaml.safe_load((METRIC_VIEW_DIR / f"{name}.yml").read_text())
    for kind in ("dimensions", "measures"):
        items = {i["name"]: i for i in body.get(kind, [])}
        for o in (overrides or {}).get(kind, []):
            items[o["name"]] = {**items.get(o["name"], {}), **o}
        body[kind] = list(items.values())
    body["source"] = source_fq
    return body


def metric_view_yaml(name: str, overrides: dict | None, source_fq: str) -> str:
    return yaml.safe_dump(metric_view_definition(name, overrides, source_fq), sort_keys=False, width=200)


# ───────────────────────────── landing zone ─────────────────────────────


@dataclass(frozen=True)
class Landing:
    """Everything environment-specific, resolved from environments.yml for one target."""

    zone: str
    cloud: str
    tenant: str
    env: str
    host: str
    account_id: str
    warehouse_id: str
    topology: str
    group_template: str
    b2b_group_template: str | None
    groups_managed_by: str
    storage_root: str | None
    identities: dict
    governance: dict
    platform_catalog: str
    platform_schema: str
    client_schema: str
    support_schema: str
    gov_catalog: str
    gov_schema: str
    container: str = "catalog"          # catalog = one catalog per client; schema = one schema
    container_catalog: str | None = None  # per client inside an existing zone catalog

    @property
    def suffix(self) -> str:
        """`_dev` on dev names only when dev and prod share a metastore."""
        return "_dev" if self.topology == "shared" and self.env == "dev" else ""

    @property
    def schema_mode(self) -> bool:
        return self.container == "schema"

    def catalog_name(self, key: str) -> str:
        """Client catalog: the bare client name (catalog mode) or the zone catalog (schema mode)."""
        return self.container_catalog if self.schema_mode else f"{key}{self.suffix}"

    def groups(self, key: str, override: list[str] | None = None) -> list[str]:
        """Client group(s): the zone templates, or the client's explicit `groups:`."""
        if override:
            return list(override)
        g = [self.group_template.format(client=key)]
        if self.b2b_group_template:
            g.append(self.b2b_group_template.format(client=key))
        return g

    def sp(self, duty: str) -> str:
        return self.identities[duty]

    def run_as(self, duty: str) -> dict:
        return {"run_as": {"service_principal_name": self.sp(duty)}}

    @property
    def exempt(self) -> list[str]:
        """Principals listed in EXCEPT of every access policy (pipeline run-as included)."""
        return [self.sp(d) for d in ("deploy_sp", "ingest_sp", "release_sp", "access_sp")] + [
            self.governance["gov_admins"]]


_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _acl(level: str, principal: str) -> dict:
    """Workspace ACL entry for a group name, a user e-mail or a service principal application id."""
    kind = ("service_principal_name" if _UUID.match(principal) else
            "user_name" if "@" in principal else "group_name")
    return {"level": level, kind: principal}


def _sp_acl(level: str, application_id: str) -> dict:
    """Workspace ACL entry for a duty service principal (always a service principal)."""
    return {"level": level, "service_principal_name": application_id}


def landing(bundle: Bundle) -> Landing:
    envs = load_environments()
    zone, env = bundle.resolve_variable(V.zone), bundle.resolve_variable(V.env)
    assert zone in envs["zones"], f"unknown zone {zone}"
    z = envs["zones"][zone]
    e = z["envs"][env]
    plat = envs["platform"]
    shared_dev = z["metastore_topology"] == "shared" and env == "dev"
    sfx = "_dev" if shared_dev else ""
    schema_mode = z.get("client_container", "catalog") == "schema"
    if schema_mode:
        assert z.get("container_catalog"), f"zone {zone}: client_container: schema needs container_catalog"
    lz = Landing(
        zone=zone, cloud=z["cloud"], tenant=z["tenant"], env=env,
        host=e["host"], account_id=e["account_id"], warehouse_id=e["warehouse_id"],
        topology=z["metastore_topology"],
        group_template=z["group_template"],
        b2b_group_template=z.get("b2b_group_template") if z.get("b2b") else None,
        groups_managed_by=z.get("groups_managed_by", "idp"),
        storage_root=e.get("storage_root"),
        identities=dict(e["identities"]),
        governance=dict(z["governance"]),
        platform_catalog=z["container_catalog"] if schema_mode else plat["catalog"] + sfx,
        platform_schema=(z.get("platform_schema") or f"fp_{plat['schema']}") + sfx if schema_mode else plat["schema"],
        client_schema=plat["client_schema"],
        support_schema=plat["support_schema"],
        gov_catalog=z.get("governance_catalog") or (z["container_catalog"] if schema_mode else plat["governance_catalog"]),
        gov_schema=z.get("governance_schema") or (f"fp_{plat['governance_schema']}" if schema_mode else plat["governance_schema"]),
        container="schema" if schema_mode else "catalog",
        container_catalog=z.get("container_catalog"),
    )
    flat = {**{k: v for k, v in e.items() if k != "identities"}, **e["identities"]}
    missing = [k for k, v in flat.items() if isinstance(v, str) and "<" in v]
    assert not missing, f"zone {zone}/{env} is not configured yet: fill {missing} in config/environments.yml"
    assert set(DUTIES) <= set(lz.identities), f"{zone}/{env}: identities must define {DUTIES}"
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
        f"target {lz.zone}_{lz.env} must deploy to {lz.host}, but the CLI is authenticated "
        f"to {actual}. Authenticate to the target's workspace (DATABRICKS_HOST) and retry.")


def load_decommissions() -> set[tuple[str, str, str]]:
    """Explicit approvals to delete a client's DATA in one zone/env (clients.yml decommission)."""
    doc = _yaml("clients.yml")
    return {(d["client"], d["zone"], d["env"]) for d in doc.get("decommission") or []}


def existing_clients(lz: Landing) -> dict[str, dict]:
    """Client catalogs already deployed in this zone/env, found by their fp_ properties."""
    out = {}
    w = _workspace()
    objs = w.schemas.list(catalog_name=lz.container_catalog) if lz.schema_mode else w.catalogs.list()
    for obj in objs:
        props = obj.properties or {}
        if props.get("fp_purpose") == "support":
            continue
        if props.get("fp_client") and props.get("fp_zone") == lz.zone and props.get("fp_env") == lz.env:
            out[props["fp_client"]] = props
    return out


# ───────────────────────────── naming ─────────────────────────────


class ClientNames:
    """Every object name for one client in one landing zone."""

    def __init__(self, c: dict, lz: Landing):
        self.key = c["key"]
        self.rkey = f"cl_{self.key}"                       # bundle resource key prefix
        self.catalog_literal = lz.catalog_name(self.key)
        # schema mode: the zone catalog exists already (prerequisite); it is not a bundle resource
        self.catalog = self.catalog_literal if lz.schema_mode else f"${{resources.catalogs.{self.rkey}.name}}"
        self.schema_literal = f"{self.key}{lz.suffix}" if lz.schema_mode else lz.client_schema
        self.support_literal = f"{self.schema_literal}_{lz.support_schema}" if lz.schema_mode else lz.support_schema
        self.schema = f"${{resources.schemas.{self.rkey}.name}}"
        self.landing = f"/Volumes/{self.catalog}/{self.schema}/landing"

    def fq(self, obj: str) -> str:
        return f"{self.catalog_literal}.{self.schema_literal}.{obj}"


def platform_ref(lz: "Landing | None" = None) -> tuple[str, str]:
    cat = lz.platform_catalog if lz is not None and lz.schema_mode else f"${{resources.catalogs.{PLATFORM_KEY}.name}}"
    return (cat, f"${{resources.schemas.{PLATFORM_KEY}.name}}")


def client_locations(here: list[dict], lz: "Landing") -> dict:
    """Per client: where its data lives and which groups read it (passed to the notebooks)."""
    out = {}
    for c in here:
        n = ClientNames(c, lz)
        out[n.key] = {"catalog": n.catalog_literal, "schema": n.schema_literal,
                      "support": n.support_literal, "groups": lz.groups(n.key, c.get("groups"))}
    return out


def gold_built(bundle: Bundle, n: ClientNames) -> bool:
    """
    True when the client's metric views exist. A Genie space can only be created over
    existing objects, so a NEW client gets its Genie space on the first deploy after its
    first build and release (deploy -> run -> deploy). var.genie_mode: auto | always | never.
    """
    mode = bundle.resolve_variable(V.genie_mode)
    if mode in ("always", "never"):
        return mode == "always"
    try:
        w = _workspace()
        return all(w.tables.exists(n.fq(v)).table_exists for v in load_release()["metric_views"])
    except Exception:  # offline validate, missing grants: skip Genie this deploy
        return False


# ───────────────────────────── per-client builders ─────────────────────────


def _grants(pairs: list[tuple[str, list[str]]]) -> list[dict]:
    return [{"principal": p, "privileges": privs} for p, privs in pairs]


def client_resources(c: dict, bundle: Bundle, lz: Landing, sources: dict,
                     retained: bool = False) -> tuple[Resources, list[dict], dict | None]:
    """Returns (resources, build-lane tasks, release task)."""
    r = Resources()
    n = ClientNames(c, lz)
    protect = bundle.resolve_variable(V.protect_data) == "true"
    groups = [] if retained else lz.groups(n.key, c.get("groups"))  # offboarded: users lose access
    life = {"lifecycle": {"prevent_destroy": True}} if protect else {}
    tags = {"fp_client": n.key, "fp_source_type": c["source_type"],
            "fp_zone": lz.zone, "fp_cloud": lz.cloud, "fp_tenant": lz.tenant, "fp_env": lz.env}
    ingest, release, access = lz.sp("ingest_sp"), lz.sp("release_sp"), lz.sp("access_sp")
    deploy = lz.sp("deploy_sp")
    # Privileges per duty. Catalog mode grants them on the client catalog; schema mode on the
    # client schema (USE CATALOG on the zone catalog is a prerequisite for the duty principals).
    duty_privs = [
        (ingest, ["USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE", "CREATE_MATERIALIZED_VIEW"]),
        (release, ["USE_SCHEMA", "SELECT", "APPLY_TAG", "CREATE_TABLE"]),
        (access, ["USE_SCHEMA", "SELECT"]),
        (deploy, ["USE_SCHEMA", "SELECT"]),          # isolation checks and benchmarks
    ]

    # 1 · Data containers + grants. The deploy SP owns them. People get read access only
    #     (no CREATE TABLE in finance); writes are reserved to ingest_sp, tagging to release_sp.
    storage_root = lz.storage_root.format(client=n.key) if lz.storage_root else None
    if not lz.schema_mode:
        r.add_catalog(n.rkey, Catalog.from_dict({
            "name": n.catalog_literal,
            "comment": f"Finance Pulse client · {c['name']} · {lz.zone}/{lz.env}",
            "properties": tags,
            **({"storage_root": storage_root} if storage_root else {}),
            "grants": _grants([(g, ["USE_CATALOG"]) for g in groups]
                              + [(sp, ["USE_CATALOG", *pr]) for sp, pr in duty_privs]),
            **life,
        }))
    r.add_schema(n.rkey, Schema.from_dict({
        "catalog_name": n.catalog,
        "name": n.schema_literal,
        "comment": f"Finance Pulse client · {c['name']} · source {c['source_type']}",
        "properties": tags,
        **({"storage_root": storage_root} if storage_root and lz.schema_mode else {}),
        "grants": _grants([(g, ["USE_SCHEMA", "SELECT"]) for g in groups]
                          + (duty_privs if lz.schema_mode else [])),
        **life,
    }))
    # Support schema: tagged release_status = support by the orchestrator (Policy S).
    # Members of support_active (time-boxed by fp_support_access) may create tables here only.
    r.add_schema(f"{n.rkey}_support", Schema.from_dict({
        "catalog_name": n.catalog,
        "name": n.support_literal,
        "comment": f"Time-boxed support work for {c['name']} (Policy S: support_active only)",
        "properties": {**tags, "fp_purpose": "support"},
        "grants": _grants([
            (lz.governance["support_active"], ["USE_SCHEMA", "CREATE_TABLE", "SELECT", "MODIFY"]),
            (access, ["USE_SCHEMA", "MANAGE"]),
        ]),
        **life,
    }))
    r.add_volume(f"{n.rkey}_landing", Volume.from_dict({
        "catalog_name": n.catalog, "schema_name": n.schema, "name": "landing",
        "volume_type": "MANAGED",
        "comment": f"Raw landing zone for {c['name']} ({c['source_type']}); service principals only",
        "grants": _grants([(ingest, ["READ_VOLUME", "WRITE_VOLUME"])]),
        **life,
    }))
    if retained or not c.get("enabled", True):
        return r, [], None  # paused or retained: data kept, compute + serving removed

    # 2 · Optional Lakeflow Connect ingestion (connections are per metastore).
    ingestion = c["ingestion"]
    lfc_pipeline_key = None
    conn = c.get("connection")
    if ingestion == "lakeflow_connect" and conn and c["source_type"] == "sql_server":
        gw = f"{n.rkey}_lfc_gateway"
        r.add_pipeline(gw, Pipeline.from_dict({
            "name": f"fp_{n.key}_lfc_gateway",
            "catalog": n.catalog, "schema": n.schema, "tags": tags, **lz.run_as("ingest_sp"),
            "gateway_definition": {
                "connection_name": conn["name"],
                "gateway_storage_catalog": n.catalog,
                "gateway_storage_schema": n.schema,
                "gateway_storage_name": f"fp_{n.key}_gateway",
            },
        }))
        lfc_pipeline_key = f"{n.rkey}_lfc_ingest"
        r.add_pipeline(lfc_pipeline_key, Pipeline.from_dict({
            "name": f"fp_{n.key}_lfc_ingest",
            "catalog": n.catalog, "schema": n.schema, "tags": tags, **lz.run_as("ingest_sp"),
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
    elif ingestion == "lakeflow_connect":
        ingestion = "external"  # files arrive in landing via a connector / storage sync

    # 2b · Direct connection: one secret scope per client holds its source credentials.
    #     Only ingest_sp reads it; the credential owner writes the values once with
    #     `databricks secrets put-secret`. No credential is ever stored in the repository.
    scope = (c.get("direct") or {}).get("secret_scope") or f"fp_{n.key}"
    if ingestion == "direct":
        r.add_secret_scope(f"{n.rkey}_source", SecretScope.from_dict({
            "name": scope,
            "permissions": [{"level": "READ", "service_principal_name": ingest}],
        }))

    # 3 · Medallion pipeline (run as ingest_sp): source-specific bronze + mapping/custom silver.
    st = sources[c["source_type"]]
    custom = c["conform"]
    libraries = [st["bronze_module"], "silver/conform_mapping.py",
                 *sorted({f"silver/{m}" for m in custom.values()})]
    mapping = {e: c["mapping_doc"][e] for e in c["entities"] if e in c["mapping_doc"]}
    pipeline_key = f"{n.rkey}_medallion"
    r.add_pipeline(pipeline_key, Pipeline.from_dict({
        "name": f"fp_{n.key}{lz.suffix}_medallion",  # unique per workspace (shared dev+prod)
        "catalog": n.catalog,
        "schema": n.schema,
        "serverless": True,
        "photon": True,
        "channel": "CURRENT",
        "root_path": PIPELINE_ROOT,
        "libraries": [{"file": {"path": f"{PIPELINE_ROOT}/{lib}"}} for lib in libraries],
        "tags": tags,
        **lz.run_as("ingest_sp"),
        # the build job (ingest_sp) triggers the update; operators may re-run it
        # deploy_sp reads update state for the isolation checks
        "permissions": [_sp_acl("CAN_RUN", ingest), _sp_acl("CAN_VIEW", deploy)] + ([_acl("CAN_RUN", lz.governance["operators"])]
                                                    if lz.governance.get("operators") else []),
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

    # 4 · Genie space per client over its metric views. Queries run as the end user, so the
    #     access policies apply to every question.
    genie_key = f"{n.rkey}_genie"
    genie_on = bool(c.get("genie")) and gold_built(bundle, n)
    if genie_on:
        r.add_genie_space(genie_key, GenieSpace.from_dict({
            "title": f"Finance Pulse · {c['name']}",
            "description": f"Finance KPIs for {c['name']} only. Data: {n.catalog_literal}.{n.schema_literal}.",
            "warehouse_id": lz.warehouse_id,
            "serialized_space": json.dumps(genie_space_body(c, n)),
            "permissions": [_acl("CAN_RUN", g) for g in groups],
        }))

    # 5 · AI/BI dashboard per client over its metric views. embed_credentials = false: each
    #     viewer queries with their own identity, so the client filter applies to viewers.
    dash_key = f"{n.rkey}_dashboard"
    if c.get("dashboard"):
        r.add_dashboard(dash_key, Dashboard.from_dict({
            "display_name": f"Finance Pulse · {c['name']}",
            "file_path": "src/dashboards/client_kpis.lvdash.json",
            "warehouse_id": lz.warehouse_id,
            "dataset_catalog": n.catalog,
            "dataset_schema": n.schema,
            "embed_credentials": False,
            "permissions": [_acl("CAN_READ", g) for g in groups],
        }))

    # 6 · Build lane (run as ingest_sp): register -> ingest -> build.
    pcat, psch = platform_ref(lz)
    groups_all = lz.groups(n.key, c.get("groups"))
    register = {
        "task_key": f"register_{n.key}",
        "notebook_task": {
            "notebook_path": "src/notebooks/register_client.py",
            "base_parameters": {
                "client_id": n.key, "client_name": c["name"],
                "catalog": n.catalog, "schema": n.schema,
                "common_catalog": pcat, "common_schema": psch,
                "source_type": c["source_type"], "ingestion": ingestion,
                "group_name": groups_all[0], "b2b_group": groups_all[1] if len(groups_all) > 1 else "",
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
    ingest_task = {"task_key": f"ingest_{n.key}", "depends_on": [{"task_key": register["task_key"]}]}
    if ingestion == "direct":
        # Direct connection: the source type's connector notebook (REST API, JDBC, Microsoft
        # Graph, SFTP) reads the source with credentials from the client's own secret scope
        # and lands raw data in the landing volume, where bronze reads it unchanged.
        ingest_task["notebook_task"] = {
            "notebook_path": st["direct_ingest"],
            "base_parameters": {"client_id": n.key, "source_type": c["source_type"],
                                "landing_path": n.landing, "entities": ",".join(c["entities"]),
                                "secret_scope": scope, "source": json.dumps(c["direct"], sort_keys=True)},
        }
    elif lfc_pipeline_key:
        ingest_task["pipeline_task"] = {"pipeline_id": f"${{resources.pipelines.{lfc_pipeline_key}.id}}"}
    else:
        ingest_task = None  # external: files are delivered to the landing volume
    build = {
        "task_key": f"build_{n.key}",
        "depends_on": [{"task_key": (ingest_task or register)["task_key"]}],
        "pipeline_task": {"pipeline_id": f"${{resources.pipelines.{pipeline_key}.id}}"},
    }

    # 7 · Release task (run as release_sp): publish the client's metric views, then apply
    #     the column tag and the release tag to every table declared in config/release.yml,
    #     then recheck. Tables the manifest does not declare stay closed (Policy A).
    rel = load_release()
    release_task = {
        "task_key": f"release_{n.key}",
        "notebook_task": {
            "notebook_path": "src/notebooks/release_client.py",
            "base_parameters": {
                "client_id": n.key,
                "catalog": n.catalog, "schema": n.schema,
                "client_column": rel["client_column"],
                "tables": json.dumps(rel["tables"]),
                "metric_views": json.dumps({
                    v: metric_view_yaml(v, c["metrics"].get(v), n.fq(spec["source"]))
                    for v, spec in rel["metric_views"].items()}),
            },
        },
    }
    return r, [t for t in (register, ingest_task, build) if t], release_task


def genie_space_body(c: dict, n: ClientNames) -> dict:
    rel = load_release()
    instructions = [
        "## PURPOSE\n",
        f"- Answer finance and accounting questions for {c['name']} only.\n",
        f"- Amounts are in {c['currency']}. Fiscal period is a calendar month stored as 'yyyy-MM'.\n",
        "## DATA\n",
        "- finance_pnl and ap_payables are metric views: select measures with MEASURE(<name>) and GROUP BY the dimensions.\n",
        "- KPI definitions (margins, ratios, ageing) live in the metric views; do not recompute them from raw columns.\n",
        "- Use silver_gl_entries only for line-level drill-down below KPI level.\n",
        *[f"- {line}\n" for line in c.get("genie_instructions", [])],
    ]
    return {
        "version": 2,
        "config": {"sample_questions": sorted([
            {"id": _id(n.key, q), "question": [q]} for q in (
                "What was revenue and gross margin % by month this year?",
                "Which legal entity had the highest opex ratio last quarter?",
                "How much accounts payable is more than 60 days overdue?",
            )], key=lambda x: x["id"])},
        "data_sources": {
            "tables": [{"identifier": n.fq("silver_gl_entries"),
                        "description": ["Conformed general-ledger lines; drill-down only."]}],
            "metric_views": [{"identifier": n.fq(v)} for v in sorted(rel["metric_views"])],
        },
        "instructions": {"text_instructions": [{"id": _id(n.key, "instr"), "content": instructions}]},
    }


# ───────────────────────────── platform ─────────────────────────────


def _sharded(prefix: str, keys: list[str], shard: int) -> list[tuple[str, list[str]]]:
    return [(f"{prefix}_{i:02d}", keys[j:j + shard])
            for i, j in enumerate(range(0, len(keys), shard), start=1)]


def platform_resources(here: list[dict], lanes: dict[str, list[dict]], releases: dict[str, dict],
                       bundle: Bundle, lz: Landing) -> Resources:
    r = Resources()
    protect = bundle.resolve_variable(V.protect_data) == "true"
    life = {"lifecycle": {"prevent_destroy": True}} if protect else {}
    pause = bundle.resolve_variable(V.pause_schedule)
    shard = int(bundle.resolve_variable(V.job_shard_size))
    emails = [e for e in bundle.resolve_variable(V.alert_emails).split(",") if e]
    notify = {"email_notifications": {"on_failure": emails}} if emails else {}
    ingest, release, access = lz.sp("ingest_sp"), lz.sp("release_sp"), lz.sp("access_sp")
    labels = {"fp_zone": lz.zone, "fp_cloud": lz.cloud, "fp_tenant": lz.tenant, "fp_env": lz.env}

    deploy = lz.sp("deploy_sp")
    plat_privs = [(sp, ["USE_SCHEMA", "SELECT", "MODIFY"]) for sp in (ingest, release, access)] + [
        (deploy, ["USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE"])]   # setup, checks, benchmarks
    if not lz.schema_mode:
        r.add_catalog(PLATFORM_KEY, Catalog.from_dict({
            "name": lz.platform_catalog,
            "comment": f"Finance Pulse platform · {lz.zone}/{lz.env} (control metadata, no client rows)",
            **({"storage_root": lz.storage_root.format(client="_platform")} if lz.storage_root else {}),
            "grants": _grants([(sp, ["USE_CATALOG", *pr]) for sp, pr in plat_privs]),
            **life,
        }))
    r.add_schema(PLATFORM_KEY, Schema.from_dict({
        "catalog_name": lz.platform_catalog if lz.schema_mode else f"${{resources.catalogs.{PLATFORM_KEY}.name}}",
        "name": lz.platform_schema,
        "comment": "Client registry, run log, isolation results, governance findings, approved cross-client aggregates",
        "properties": labels,
        **({"grants": _grants(plat_privs)} if lz.schema_mode else {}),
        **life,
    }))
    # The orchestrator (deploy_sp) triggers the other platform jobs, so deploy_sp holds
    # CAN_MANAGE_RUN on them whoever deployed the bundle. Operators (platform on-call) may
    # trigger the platform jobs; they cannot change them.
    run_perm = {"permissions": [_sp_acl("CAN_MANAGE_RUN", lz.sp("deploy_sp"))]
                + ([_acl("CAN_MANAGE_RUN", lz.governance["operators"])] if lz.governance.get("operators") else [])}
    pcat, psch = platform_ref(lz)
    common = {"common_catalog": pcat, "common_schema": psch}
    gov = {"gov_catalog": lz.gov_catalog, "gov_schema": lz.gov_schema}
    locations = client_locations(here, lz)
    clients_json = json.dumps(locations, sort_keys=True)
    policies_on = bundle.resolve_variable(V.access_policies) == "true"
    client_column = load_release()["client_column"]

    # Build shards (ingest_sp) and release shards (release_sp), same client grouping.
    build_jobs = _sharded("fp_build_shard", list(lanes), shard)
    release_jobs = _sharded("fp_release_shard", list(releases), shard)
    for key, ids in build_jobs:
        r.add_job(key, Job.from_dict({
            "name": key, **lz.run_as("ingest_sp"), **run_perm,
            "description": f"Finance Pulse build · {lz.zone}/{lz.env} · {', '.join(ids)}",
            "max_concurrent_runs": 1, "tags": {"fp_component": "build", **labels},
            "tasks": [t for k in ids for t in lanes[k]], **notify,
        }))
    for key, ids in release_jobs:
        r.add_job(key, Job.from_dict({
            "name": key, **lz.run_as("release_sp"), **run_perm,
            "description": f"Finance Pulse release (metric views + release tags) · {lz.zone}/{lz.env} · {', '.join(ids)}",
            "max_concurrent_runs": 1, "tags": {"fp_component": "release", **labels},
            "tasks": [releases[k] for k in ids], **notify,
        }))

    # Access sync (access_sp): gov.sec.client_access rows for this zone/env = clients.yml.
    r.add_job("fp_access_sync", Job.from_dict({
        "name": "fp_access_sync", **lz.run_as("access_sp"), **run_perm,
        "description": "Writes gov.sec.client_access (client -> group) for every client placed in this zone/env",
        "max_concurrent_runs": 1, "tags": {"fp_component": "access", **labels},
        "tasks": [{"task_key": "sync_client_access", "notebook_task": {
            "notebook_path": "src/notebooks/sync_client_access.py",
            "base_parameters": {**gov, "zone": lz.zone, "env": lz.env, "access": json.dumps(
                {k: v["groups"] for k, v in locations.items()}),
                # schema mode: client groups also need USE CATALOG on the shared zone catalog
                "use_catalog": lz.container_catalog if lz.schema_mode else ""}}}],
        **notify,
    }))

    # Orchestrator (deploy_sp, the IaC identity): attach policies, then build and release.
    after_build = [{"task_key": f"run_{b}"} for b, _ in build_jobs] or [{"task_key": "access_sync"}]
    after_release = [{"task_key": f"run_{k}"} for k, _ in release_jobs] or [{"task_key": "access_sync"}]
    r.add_job("fp_orchestrator", Job.from_dict({
        "name": "fp_orchestrator", **lz.run_as("deploy_sp"), **run_perm,
        "description": (f"Finance Pulse daily run ({lz.zone}/{lz.env}): setup -> access policies -> "
                        "access sync -> build -> release -> isolation checks -> benchmarks"),
        "max_concurrent_runs": 1, "tags": {"fp_component": "orchestrator", **labels},
        "schedule": {"quartz_cron_expression": "0 0 4 * * ?", "timezone_id": "UTC", "pause_status": pause},
        "tasks": [
            {"task_key": "platform_setup",
             "notebook_task": {"notebook_path": "src/notebooks/platform_setup.py",
                               "base_parameters": {**common, "active_clients": ",".join(lanes)}}},
            *([{"task_key": "secure_catalogs", "depends_on": [{"task_key": "platform_setup"}],
                "notebook_task": {"notebook_path": "src/notebooks/secure_catalogs.py",
                                  "base_parameters": {**gov, "clients": clients_json,
                                                      "container": lz.container,
                                                      "exempt": ",".join(lz.exempt),
                                                      "support_all": lz.governance["support_all"]}}}]
              if policies_on else []),
            {"task_key": "access_sync",
             "depends_on": [{"task_key": "secure_catalogs" if policies_on else "platform_setup"}],
             "run_job_task": {"job_id": "${resources.jobs.fp_access_sync.id}"}},
            *[{"task_key": f"run_{k}", "depends_on": [{"task_key": "access_sync"}],
               "run_job_task": {"job_id": f"${{resources.jobs.{k}.id}}"}} for k, _ in build_jobs],
            *[{"task_key": f"run_{k}", "depends_on": after_build, "run_if": "ALL_DONE",
               "run_job_task": {"job_id": f"${{resources.jobs.{k}.id}}"}} for k, _ in release_jobs],
            {"task_key": "isolation_checks", "run_if": "ALL_DONE", "depends_on": after_release,
             "notebook_task": {"notebook_path": "src/notebooks/isolation_checks.py",
                               "base_parameters": {**common, "client_column": client_column}}},
            {"task_key": "cross_client_benchmark", "depends_on": [{"task_key": "isolation_checks"}],
             "notebook_task": {"notebook_path": "src/notebooks/cross_client_benchmark.py",
                               "base_parameters": {**common, "min_clients": "3"}}},
        ],
        **notify,
    }))

    # Governance audit (release_sp, hourly): recheck released tables, alert on tag changes
    # by people, catalogs created outside the deploy SP, and tables still closed after N hours.
    r.add_job("fp_governance_audit", Job.from_dict({
        "name": "fp_governance_audit", **lz.run_as("release_sp"), **run_perm,
        "description": "Recheck release tags; alert on manual tag changes, unmanaged catalogs, tables left closed",
        "max_concurrent_runs": 1, "tags": {"fp_component": "governance", **labels},
        "schedule": {"quartz_cron_expression": "0 15 * * * ?", "timezone_id": "UTC", "pause_status": pause},
        "tasks": [{"task_key": "governance_audit", "notebook_task": {
            "notebook_path": "src/notebooks/governance_audit.py",
            "base_parameters": {**common, "clients": clients_json, "client_column": client_column,
                                "service_principals": ",".join(lz.identities[d] for d in DUTIES),
                                "deploy_sp": lz.sp("deploy_sp"), "closed_hours": "6",
                                "lookback_hours": "2"}}}],
        **notify,
    }))

    # Support access (access_sp): grant on a ticket, revoke, and an hourly safety net.
    support_params = {**common, **gov, "account_host": ACCOUNT_HOSTS[lz.cloud],
                      "account_id": lz.account_id, "support_active": lz.governance["support_active"],
                      "groups_managed_by": lz.groups_managed_by, "clients": clients_json,
                      "secret_scope": "fp_access"}
    r.add_job("fp_support_access", Job.from_dict({
        "name": "fp_support_access", **lz.run_as("access_sp"), **run_perm,
        "description": "Time-boxed support access on a ticket: action=grant|revoke, ticket_id, client, user_name, hours",
        "tags": {"fp_component": "support", **labels},
        "parameters": [{"name": p, "default": d} for p, d in
                       (("action", "grant"), ("ticket_id", ""), ("client", ""), ("user_name", ""),
                        ("hours", "24"), ("retention_hours", "72"))],
        "tasks": [{"task_key": "support_access", "notebook_task": {
            "notebook_path": "src/notebooks/support_access.py", "base_parameters": support_params}}],
        **notify,
    }))
    r.add_job("fp_support_safety_net", Job.from_dict({
        "name": "fp_support_safety_net", **lz.run_as("access_sp"), **run_perm,
        "description": "Hourly: revoke expired support access and drop support tables older than the retention",
        "max_concurrent_runs": 1, "tags": {"fp_component": "support", **labels},
        "schedule": {"quartz_cron_expression": "0 45 * * * ?", "timezone_id": "UTC", "pause_status": pause},
        "parameters": [{"name": p, "default": d} for p, d in
                       (("action", "expire"), ("ticket_id", ""), ("client", ""), ("user_name", ""),
                        ("hours", "0"), ("retention_hours", "72"))],
        "tasks": [{"task_key": "expire_support_access", "notebook_task": {
            "notebook_path": "src/notebooks/support_access.py", "base_parameters": support_params}}],
        **notify,
    }))

    # Governance setup (gov_sp, member of gov_admins): gov.sec objects, once per metastore.
    r.add_job("fp_governance_setup", Job.from_dict({
        "name": "fp_governance_setup", **lz.run_as("gov_sp"), **run_perm,
        "description": "Creates gov.sec (client_access, support_access, client_filter, deny_all, support_only)",
        "max_concurrent_runs": 1, "tags": {"fp_component": "governance", **labels},
        "tasks": [{"task_key": "governance_setup", "notebook_task": {
            "notebook_path": "src/notebooks/governance_setup.py",
            "base_parameters": {**gov, "support_active": lz.governance["support_active"],
                                "gov_admins": lz.governance["gov_admins"],
                                "access_sp": access, "release_sp": release, "deploy_sp": lz.sp("deploy_sp"),
                                "storage_root": lz.storage_root.format(client="_gov") if lz.storage_root else ""}}}],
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
    releases: dict[str, dict] = {}
    for c in here:
        r, lane, rel = client_resources(c, bundle, lz, sources)
        resources.add_resources(r)
        if lane:
            lanes[c["key"]], releases[c["key"]] = lane, rel
    # Data protection. prevent_destroy only guards resources that are still declared, so in
    # protected envs every client whose data already exists here but is no longer placed
    # here (removed, or moved to another cloud) keeps its catalog/schemas/volume until
    # clients.yml carries an explicit `decommission` approval for this zone/env. Its users
    # lose access at once (no client group grants, no gov.sec.client_access row).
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
            kept = {"key": key, "name": f"{key} (retained)",
                    "source_type": props.get("fp_source_type", "unknown")}
            r, _, _ = client_resources(kept, bundle, lz, sources, retained=True)
            resources.add_resources(r)
            print(f"retaining data of {key} in {lz.zone}/{lz.env} (no decommission approval)")
    resources.add_resources(platform_resources(here, lanes, releases, bundle, lz))
    return resources
