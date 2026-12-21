"""Render the bundle offline for every real zone/env (placeholders filled with dummies) and
check the portability contract: same artefacts everywhere, only environment values differ."""
import copy
import json
import re
import sys
from pathlib import Path

import pytest
import yaml
from databricks.bundles.core import Bundle

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import resources.generator as gen  # noqa: E402

REAL = gen.load_environments()
TARGETS = [(z, e) for z in REAL["zones"] for e in ("dev", "prod")]
PLATFORM_JOBS = ["fp_access_sync", "fp_governance_audit", "fp_governance_setup", "fp_orchestrator",
                 "fp_support_access", "fp_support_safety_net"]


def filled(envs):
    """Replace <placeholders> with dummy values so real zones can be rendered offline."""
    def fill(v):
        if isinstance(v, dict):
            return {k: fill(x) for k, x in v.items()}
        if isinstance(v, str):
            return re.sub(r"<([^>]+)>", lambda m: re.sub(r"[^a-z0-9-]", "-", m.group(1)), v)
        return v
    e = copy.deepcopy(envs)
    for z in e["zones"].values():
        z["envs"] = fill(z["envs"])
    return e


def render(monkeypatch, zone, env, clients_override=None, topology=None, existing=None,
           approvals=None, zone_extra=None, policies="true"):
    envs = filled(REAL)
    if topology:
        envs["zones"][zone]["metastore_topology"] = topology
    envs["zones"][zone].update(zone_extra or {})
    monkeypatch.setattr(gen, "load_environments", lambda: envs)
    monkeypatch.setattr(gen, "guard_host", lambda lz: None)
    monkeypatch.setattr(gen, "existing_clients", lambda lz: existing or {})
    monkeypatch.setattr(gen, "load_decommissions", lambda: approvals or set())
    if clients_override is not None:
        monkeypatch.setattr(gen, "load_clients", lambda: clients_override)
    b = Bundle(target=f"{zone}_{env}", variables={
        "zone": zone, "env": env, "genie_mode": "always",
        "protect_data": "true" if env == "prod" else "false", "job_shard_size": "100",
        "alert_emails": "", "pause_schedule": "PAUSED", "access_policies": policies})
    return gen.load_resources(b), envs


def client_keys(env="dev"):
    return sorted(c["key"] for c in gen.load_clients() if env == "dev" or c["release"] == "prod")


@pytest.mark.parametrize("zone,env", TARGETS)
def test_real_zone_catalog_per_client(monkeypatch, zone, env):
    rs, envs = render(monkeypatch, zone, env, clients_override=[
        {**c, "zones": [zone]} for c in gen.load_clients()])          # project moved to this zone
    keys = client_keys(env)
    names = sorted(c.name for k, c in rs.catalogs.items() if k != gen.PLATFORM_KEY)
    assert names == keys, "catalog name must be the bare client name"
    plat = rs.catalogs[gen.PLATFORM_KEY]
    assert plat.name == "finance_pulse_platform"
    cloud = envs["zones"][zone]["cloud"]
    prefix = {"gcp": "gs://", "azure": "abfss://", "aws": "s3://"}[cloud]
    for k, c in rs.catalogs.items():
        assert c.storage_root.startswith(prefix), (k, c.storage_root)
    for k, s in rs.schemas.items():
        if k != gen.PLATFORM_KEY:
            assert s.name == ("support" if k.endswith("_support") else "finance")
    # Same artefact set in every zone: pipelines + dashboards per client, two platform jobs.
    assert sorted(rs.pipelines) == sorted(f"cl_{k}_medallion" for k in keys)
    assert sorted(rs.jobs) == sorted(["fp_build_shard_01", "fp_release_shard_01", *PLATFORM_JOBS])


def test_b2b_guest_group_only_in_cio(monkeypatch):
    for zone, expect_b2b in [("azure_cio", True), ("azure_tfo", False), ("gcp_tfo", False),
                             ("aws_tfo", False), ("client_example", False)]:
        rs, _ = render(monkeypatch, zone, "prod", clients_override=[
            {**c, "zones": [zone]} for c in gen.load_clients()])
        principals = {g.principal for c in rs.catalogs.values() for g in (c.grants or [])}
        assert ("fp-northwind_retail-b2b-guests" in principals) == expect_b2b, zone
        assert "fp-northwind_retail-users" in principals


def test_prod_protects_data_dev_does_not(monkeypatch):
    rs, _ = render(monkeypatch, "gcp_tfo", "prod")
    assert all(c.lifecycle and c.lifecycle.prevent_destroy for c in rs.catalogs.values())
    rs, _ = render(monkeypatch, "gcp_tfo", "dev")
    assert not any(c.lifecycle and c.lifecycle.prevent_destroy for c in rs.catalogs.values())


def test_shared_metastore_suffixes_dev_only(monkeypatch):
    rs, _ = render(monkeypatch, "azure_tfo", "dev", topology="shared",
                   clients_override=[{**c, "zones": ["azure_tfo"]} for c in gen.load_clients()])
    assert rs.catalogs["cl_northwind_retail"].name == "northwind_retail_dev"
    rs, _ = render(monkeypatch, "azure_tfo", "prod", topology="shared",
                   clients_override=[{**c, "zones": ["azure_tfo"]} for c in gen.load_clients()])
    assert rs.catalogs["cl_northwind_retail"].name == "northwind_retail"


def test_client_level_portability(monkeypatch):
    """One client moved to azure_cio: it leaves gcp_tfo and is the only client in azure_cio."""
    clients = gen.load_clients()
    moved = [{**c, "zones": ["azure_cio"]} if c["key"] == "tailspin_health" else c for c in clients]
    gcp, _ = render(monkeypatch, "gcp_tfo", "dev", clients_override=moved)
    az, _ = render(monkeypatch, "azure_cio", "dev", clients_override=moved)
    assert "cl_tailspin_health" not in gcp.catalogs
    assert [k for k in az.catalogs if k != gen.PLATFORM_KEY] == ["cl_tailspin_health"]


def test_paused_client_keeps_data_drops_compute(monkeypatch):
    clients = [{**c, "zones": ["gcp_tfo"], "enabled": c["key"] != "northwind_retail"}
               for c in gen.load_clients()]
    rs, _ = render(monkeypatch, "gcp_tfo", "prod", clients_override=clients)
    assert "cl_northwind_retail" in rs.catalogs and "cl_northwind_retail_landing" in rs.volumes
    assert "cl_northwind_retail_medallion" not in rs.pipelines
    assert "cl_northwind_retail_dashboard" not in rs.dashboards


def test_prod_retains_data_of_removed_client_until_approved(monkeypatch):
    clients = [c for c in gen.load_clients() if c["key"] != "fabrikam_logistics"]
    seen = {"fabrikam_logistics": {"fp_client": "fabrikam_logistics", "fp_source_type": "sftp_csv"}}
    rs, _ = render(monkeypatch, "gcp_tfo", "prod", clients_override=clients, existing=seen)
    assert "cl_fabrikam_logistics" in rs.catalogs and "cl_fabrikam_logistics_landing" in rs.volumes
    assert rs.catalogs["cl_fabrikam_logistics"].lifecycle.prevent_destroy
    assert "cl_fabrikam_logistics_medallion" not in rs.pipelines
    rs, _ = render(monkeypatch, "gcp_tfo", "prod", clients_override=clients, existing=seen,
                   approvals={("fabrikam_logistics", "gcp_tfo", "prod")})
    assert "cl_fabrikam_logistics" not in rs.catalogs


def test_dev_does_not_retain(monkeypatch):
    clients = [c for c in gen.load_clients() if c["key"] != "fabrikam_logistics"]
    rs, _ = render(monkeypatch, "gcp_tfo", "dev", clients_override=clients,
                   existing={"fabrikam_logistics": {"fp_source_type": "sftp_csv"}})
    assert "cl_fabrikam_logistics" not in rs.catalogs


def test_zone_without_clients_has_no_build_shard(monkeypatch):
    rs, _ = render(monkeypatch, "gcp_tfo", "dev", clients_override=[])
    assert sorted(rs.jobs) == sorted(PLATFORM_JOBS)
    iso = next(t for t in rs.jobs["fp_orchestrator"].tasks if t.task_key == "isolation_checks")
    assert [d.task_key for d in iso.depends_on] == ["access_sync"]


@pytest.mark.parametrize("zone", ["aws_tfo", "client_example"])
def test_unconfigured_zone_is_refused(monkeypatch, zone):
    """Zones whose values are still <placeholders> cannot be deployed for real."""
    monkeypatch.setattr(gen, "guard_host", lambda lz: None)
    b = Bundle(target=f"{zone}_dev", variables={
        "zone": zone, "env": "dev", "genie_mode": "always", "protect_data": "false", "job_shard_size": "100",
        "alert_emails": "", "pause_schedule": "PAUSED", "access_policies": "true"})
    with pytest.raises(AssertionError, match="not configured yet"):
        gen.landing(b)


def test_aws_zone_uses_s3_storage(monkeypatch):
    rs, _ = render(monkeypatch, "aws_tfo", "prod", clients_override=[
        {**c, "zones": ["aws_tfo"]} for c in gen.load_clients()])
    roots = {c.storage_root for k, c in rs.catalogs.items() if k != gen.PLATFORM_KEY}
    assert roots and all(r.startswith("s3://") and r.endswith(f"/{n}") for r, n in
                         zip(sorted(roots), sorted(c.name for k, c in rs.catalogs.items() if k != gen.PLATFORM_KEY)))


def test_client_owned_zone_holds_only_its_client(monkeypatch):
    """A client placed in its own (client-owned) account leaves the TFO zone and lands alone there."""
    clients = [{**c, "zones": ["client_example"]} if c["key"] == "contoso_manufacturing"
               else {**c, "zones": ["azure_tfo"]} for c in gen.load_clients()]
    own, _ = render(monkeypatch, "client_example", "prod", clients_override=clients)
    tfo, _ = render(monkeypatch, "azure_tfo", "prod", clients_override=clients)
    assert [c.name for k, c in own.catalogs.items() if k != gen.PLATFORM_KEY] == ["contoso_manufacturing"]
    assert "cl_contoso_manufacturing" not in tfo.catalogs
    assert "fp-contoso_manufacturing-users" in {g.principal for g in own.catalogs["cl_contoso_manufacturing"].grants}


# ───────────────────────── access model (Secure by Design) ─────────────────────────


def privs(g):
    return sorted(getattr(p, "value", p) for p in g.privileges)


def all_in(zone):
    return [{**c, "zones": [zone]} for c in gen.load_clients()]


def _ids(envs, zone, env):
    return envs["zones"][zone]["envs"][env]["identities"]


def test_every_job_and_pipeline_runs_as_its_duty_principal(monkeypatch):
    rs, envs = render(monkeypatch, "azure_tfo", "prod")
    ids = _ids(envs, "azure_tfo", "prod")
    expect = {"fp_orchestrator": "deploy_sp", "fp_build_shard_01": "ingest_sp",
              "fp_release_shard_01": "release_sp", "fp_access_sync": "access_sp",
              "fp_governance_audit": "release_sp", "fp_support_access": "access_sp",
              "fp_support_safety_net": "access_sp", "fp_governance_setup": "gov_sp"}
    for job, duty in expect.items():
        assert rs.jobs[job].run_as.service_principal_name == ids[duty], job
    for key, p in rs.pipelines.items():
        assert p.run_as.service_principal_name == ids["ingest_sp"], key


def test_people_read_only_and_only_their_own_client(monkeypatch):
    rs, envs = render(monkeypatch, "azure_cio", "prod", clients_override=[
        {**c, "zones": ["azure_cio"]} for c in gen.load_clients()])
    sps = set(_ids(envs, "azure_cio", "prod").values())
    for k, cat in rs.catalogs.items():
        if k == gen.PLATFORM_KEY:
            assert {g.principal for g in cat.grants} <= sps, "platform catalog: service principals only"
            continue
        client = cat.name
        people = {g.principal: privs(g) for g in cat.grants if g.principal not in sps}
        assert set(people) == {f"fp-{client}-users", f"fp-{client}-b2b-guests"}, k
        assert all(p == ["USE_CATALOG"] for p in people.values()), "people get no write privilege"
    for k, sch in rs.schemas.items():
        if k == gen.PLATFORM_KEY or k.endswith("_support"):
            continue
        for g in sch.grants:
            assert set(privs(g)) <= {"USE_SCHEMA", "SELECT"}, (k, g)


def test_landing_volume_service_principals_only(monkeypatch):
    rs, envs = render(monkeypatch, "gcp_tfo", "prod", clients_override=all_in("gcp_tfo"))
    ingest = _ids(envs, "gcp_tfo", "prod")["ingest_sp"]
    for k, v in rs.volumes.items():
        assert [g.principal for g in v.grants] == [ingest], k


def test_support_schema_per_client_for_support_active_only(monkeypatch):
    rs, envs = render(monkeypatch, "gcp_tfo", "prod", clients_override=all_in("gcp_tfo"))
    active = envs["zones"]["gcp_tfo"]["governance"]["support_active"]
    support = {k: s for k, s in rs.schemas.items() if k.endswith("_support")}
    assert sorted(support) == sorted(f"cl_{k}_support" for k in client_keys("prod"))
    for s in support.values():
        people = [g for g in s.grants if not g.principal.startswith("gcp-tfo-prod-")]
        assert [g.principal for g in people] == [active]
        assert "CREATE_TABLE" in privs(people[0])


def test_dashboards_query_as_viewer(monkeypatch):
    rs, _ = render(monkeypatch, "gcp_tfo", "prod", clients_override=all_in("gcp_tfo"))
    assert rs.dashboards and all(d.embed_credentials is False for d in rs.dashboards.values())


def test_policies_exempt_pipeline_identity(monkeypatch):
    rs, envs = render(monkeypatch, "gcp_tfo", "prod", clients_override=all_in("gcp_tfo"))
    task = next(t for t in rs.jobs["fp_orchestrator"].tasks if t.task_key == "secure_catalogs")
    exempt = task.notebook_task.base_parameters["exempt"].split(",")
    ids = _ids(envs, "gcp_tfo", "prod")
    assert ids["ingest_sp"] in exempt and ids["deploy_sp"] in exempt
    assert ids["gov_sp"] not in exempt  # gov_sp acts through gov_admins
    assert envs["zones"]["gcp_tfo"]["governance"]["gov_admins"] in exempt


def test_access_sync_matches_placement(monkeypatch):
    clients = [{**c, "zones": ["azure_cio"]} if c["key"] == "tailspin_health" else {**c, "zones": ["azure_tfo"]}
               for c in gen.load_clients()]
    rs, _ = render(monkeypatch, "azure_cio", "prod", clients_override=clients)
    params = rs.jobs["fp_access_sync"].tasks[0].notebook_task.base_parameters
    assert json.loads(params["access"]) == {
        "tailspin_health": ["fp-tailspin_health-users", "fp-tailspin_health-b2b-guests"]}


def test_retained_client_loses_access(monkeypatch):
    clients = [c for c in gen.load_clients() if c["key"] != "fabrikam_logistics"]
    seen = {"fabrikam_logistics": {"fp_client": "fabrikam_logistics", "fp_source_type": "sftp_csv"}}
    rs, envs = render(monkeypatch, "gcp_tfo", "prod", clients_override=clients, existing=seen)
    sps = set(_ids(envs, "gcp_tfo", "prod").values())
    assert {g.principal for g in rs.catalogs["cl_fabrikam_logistics"].grants} <= sps
    access = json.loads(rs.jobs["fp_access_sync"].tasks[0].notebook_task.base_parameters["access"])
    assert "fabrikam_logistics" not in access


def test_release_task_carries_client_metric_views(monkeypatch):
    rs, _ = render(monkeypatch, "gcp_tfo", "prod", clients_override=all_in("gcp_tfo"))
    task = next(t for t in rs.jobs["fp_release_shard_01"].tasks if t.task_key == "release_fabrikam_logistics")
    views = json.loads(task.notebook_task.base_parameters["metric_views"])
    assert sorted(views) == ["ap_payables", "finance_pnl"]
    pnl = yaml.safe_load(views["finance_pnl"])
    assert pnl["source"] == "fabrikam_logistics.finance.silver_gl_entries"
    opex = next(m for m in pnl["measures"] if m["name"] == "opex")
    assert "'OTHER'" in opex["expr"], "client override replaces the shared measure"


def _direct_client(**direct):
    base = next(c for c in gen.load_clients() if c["key"] == "adventure_works")
    return {**base, "zones": ["azure_tfo"], "ingestion": "direct",
            "direct": direct or {"url": "jdbc:sqlserver://h:1433;databaseName=d", "tables": {
                "gl_entries": "dbo.GL", "ap_invoices": "dbo.AP"}}}


def _tasks(rs):
    return {t.task_key: t for j in rs.jobs.values() for t in (j.tasks or [])}


def test_direct_connection_runs_connector_as_ingest_sp(monkeypatch):
    rs, envs = render(monkeypatch, "azure_tfo", "prod", clients_override=[_direct_client()])
    ids = _ids(envs, "azure_tfo", "prod")
    task = _tasks(rs)["ingest_adventure_works"]
    assert task.notebook_task.notebook_path == "src/ingest/jdbc_extract.py"
    params = task.notebook_task.base_parameters
    assert params["secret_scope"] == "fp_adventure_works"
    assert json.loads(params["source"])["tables"]["gl_entries"] == "dbo.GL"
    scope = rs.secret_scopes["cl_adventure_works_source"]
    assert scope.name == "fp_adventure_works"
    assert [(getattr(p.level, "value", p.level), p.service_principal_name) for p in scope.permissions] == [
        ("READ", ids["ingest_sp"])], "only ingest_sp may read source credentials"
    assert sorted(rs.pipelines) == ["cl_adventure_works_medallion"], "direct needs no Lakeflow Connect pipeline"


def test_no_secret_scope_without_direct_connection(monkeypatch):
    base = next(c for c in gen.load_clients() if c["key"] == "adventure_works")
    rs, _ = render(monkeypatch, "azure_tfo", "prod", clients_override=[{**base, "zones": ["azure_tfo"]}])
    assert not rs.secret_scopes
    assert "ingest_adventure_works" not in _tasks(rs), "external files need no ingest task"


def test_rest_api_client_uses_direct_connection(monkeypatch):
    rs, _ = render(monkeypatch, "azure_cio", "prod", clients_override=all_in("azure_cio"))
    task = _tasks(rs)["ingest_tailspin_health"]
    assert task.notebook_task.notebook_path == "src/ingest/rest_api.py"
    assert "cl_tailspin_health_source" in rs.secret_scopes


def test_direct_connection_requires_settings(monkeypatch):
    doc = gen._yaml("clients.yml")
    bad = {**doc, "clients": [{**doc["clients"][-1], "ingestion": "direct", "direct": {"url": "jdbc:x"}}]}
    monkeypatch.setattr(gen, "_yaml", lambda f, _o=gen._yaml: bad if f == "clients.yml" else _o(f))
    with pytest.raises(AssertionError, match="direct connection needs"):
        gen.load_clients()


def test_operators_may_run_platform_jobs_and_client_builds(monkeypatch):
    rs, envs = render(monkeypatch, "azure_tfo", "prod", clients_override=all_in("azure_tfo"))
    op = envs["zones"]["azure_tfo"]["governance"]["operators"]
    ids = envs["zones"]["azure_tfo"]["envs"]["prod"]["identities"]
    for key, job in rs.jobs.items():
        levels = {(getattr(p.level, "value", p.level), p.group_name or p.service_principal_name)
                  for p in job.permissions or []}
        # trigger only; definitions stay CI-owned (deploy_sp: the orchestrator triggers the jobs)
        assert levels == {("CAN_MANAGE_RUN", op), ("CAN_MANAGE_RUN", ids["deploy_sp"])}, key
    for key, p in rs.pipelines.items():
        if key.endswith("_medallion"):
            assert {(getattr(x.level, "value", x.level), x.group_name or x.service_principal_name)
                    for x in p.permissions} == {("CAN_RUN", op), ("CAN_RUN", ids["ingest_sp"]),
                                               ("CAN_VIEW", ids["deploy_sp"])}


SCHEMA_MODE = {"client_container": "schema", "container_catalog": "zone_cat"}


def _here(zone):
    return [{**c, "zones": [zone]} for c in gen.load_clients()]


def _job_params(job):
    return {t.task_key: (t.notebook_task.base_parameters if t.notebook_task else None) for t in job.tasks}


def test_schema_mode_places_clients_as_schemas(monkeypatch):
    rs, _ = render(monkeypatch, "azure_tfo", "dev", clients_override=_here("azure_tfo"),
                   zone_extra=SCHEMA_MODE)
    assert not rs.catalogs, "schema mode creates no catalogs"
    keys = client_keys("dev")
    client = {k: s for k, s in rs.schemas.items() if k.startswith("cl_") and not k.endswith("_support")}
    assert sorted(s.name for s in client.values()) == keys
    assert all(s.catalog_name == "zone_cat" for s in rs.schemas.values())
    assert rs.schemas["cl_northwind_retail_support"].name == "northwind_retail_support"
    assert rs.schemas[gen.PLATFORM_KEY].name == "fp_control"
    # duty privileges move from the (absent) catalog to the client schema
    principals = {g.principal for g in rs.schemas["cl_northwind_retail"].grants}
    assert "fp-northwind_retail-users" in principals and len(principals) >= 5
    # notebooks receive the client location map instead of catalog names
    params = _job_params(rs.jobs["fp_orchestrator"])
    loc = json.loads(params["secure_catalogs"]["clients"])["northwind_retail"]
    assert loc == {"catalog": "zone_cat", "schema": "northwind_retail",
                   "support": "northwind_retail_support", "groups": ["fp-northwind_retail-users"]}
    sync = _job_params(rs.jobs["fp_access_sync"])["sync_client_access"]
    assert sync["use_catalog"] == "zone_cat"


def test_schema_mode_shared_metastore_suffixes_schemas(monkeypatch):
    rs, _ = render(monkeypatch, "azure_tfo", "dev", topology="shared",
                   clients_override=_here("azure_tfo"), zone_extra=SCHEMA_MODE)
    assert rs.schemas["cl_northwind_retail"].name == "northwind_retail_dev"
    assert rs.schemas["cl_northwind_retail_support"].name == "northwind_retail_dev_support"
    assert rs.schemas[gen.PLATFORM_KEY].name == "fp_control_dev"
    rs, _ = render(monkeypatch, "azure_tfo", "prod", topology="shared",
                   clients_override=_here("azure_tfo"), zone_extra=SCHEMA_MODE)
    assert rs.schemas["cl_northwind_retail"].name == "northwind_retail"
    assert rs.schemas["cl_northwind_retail"].lifecycle.prevent_destroy


def test_schema_mode_requires_container_catalog(monkeypatch):
    with pytest.raises(Exception, match="container_catalog"):
        render(monkeypatch, "azure_tfo", "dev", zone_extra={"client_container": "schema"})


def test_access_policies_off_skips_secure_catalogs(monkeypatch):
    on, _ = render(monkeypatch, "azure_tfo", "dev")
    off, _ = render(monkeypatch, "azure_tfo", "dev", policies="false")
    assert "secure_catalogs" in _job_params(on.jobs["fp_orchestrator"])
    tasks = {t.task_key: t for t in off.jobs["fp_orchestrator"].tasks}
    assert "secure_catalogs" not in tasks
    assert [d.task_key for d in tasks["access_sync"].depends_on] == ["platform_setup"]


def test_client_groups_override(monkeypatch):
    clients = [{**c, "zones": ["azure_tfo"], **({"groups": ["finance_controllers"]}
               if c["key"] == "northwind_retail" else {})} for c in gen.load_clients()]
    rs, _ = render(monkeypatch, "azure_tfo", "prod", clients_override=clients)
    principals = {g.principal for g in rs.catalogs["cl_northwind_retail"].grants}
    assert "finance_controllers" in principals and "fp-northwind_retail-users" not in principals


def test_duty_principals_can_run_what_they_orchestrate(monkeypatch):
    """The orchestrator (deploy_sp) triggers the jobs and reads pipelines whoever deployed them."""
    rs, envs = render(monkeypatch, "gcp_tfo", "prod", clients_override=_here("gcp_tfo"))
    ids = envs["zones"]["gcp_tfo"]["envs"]["prod"]["identities"]
    for key in PLATFORM_JOBS:
        assert any(p.service_principal_name == ids["deploy_sp"]
                   and getattr(p.level, "value", p.level) == "CAN_MANAGE_RUN"
                   for p in rs.jobs[key].permissions), key
    for p in rs.pipelines.values():
        levels = {(x.service_principal_name, getattr(x.level, "value", x.level)) for x in p.permissions}
        assert (ids["ingest_sp"], "CAN_RUN") in levels and (ids["deploy_sp"], "CAN_VIEW") in levels


def test_pipeline_names_unique_when_dev_and_prod_share_a_workspace(monkeypatch):
    dev, _ = render(monkeypatch, "azure_tfo", "dev", topology="shared", clients_override=_here("azure_tfo"))
    prod, _ = render(monkeypatch, "azure_tfo", "prod", topology="shared", clients_override=_here("azure_tfo"))
    assert not {p.name for p in dev.pipelines.values()} & {p.name for p in prod.pipelines.values()}


def test_client_principals_map_to_acl_kinds():
    assert gen._acl("CAN_READ", "fp-x-users") == {"level": "CAN_READ", "group_name": "fp-x-users"}
    assert gen._acl("CAN_READ", "a@b.com") == {"level": "CAN_READ", "user_name": "a@b.com"}
    sp = "00000000-0000-4000-8000-000000000001"
    assert gen._acl("CAN_RUN", sp) == {"level": "CAN_RUN", "service_principal_name": sp}
