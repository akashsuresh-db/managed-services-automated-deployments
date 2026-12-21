"""Render the bundle offline for every real zone/env (placeholders filled with dummies) and
check the portability contract: same artefacts everywhere, only environment values differ."""
import copy
import re
import sys
from pathlib import Path

import pytest
from databricks.bundles.core import Bundle

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import resources.generator as gen  # noqa: E402

REAL = gen.load_environments()
TARGETS = [(z, e) for z in REAL["zones"] for e in ("dev", "prod")]


def filled(envs):
    """Replace <placeholders> with dummy values so real zones can be rendered offline."""
    e = copy.deepcopy(envs)
    for z in e["zones"].values():
        for v in z["envs"].values():
            for k, val in v.items():
                if isinstance(val, str):
                    v[k] = re.sub(r"<([^>]+)>", lambda m: re.sub(r"[^a-z0-9-]", "-", m.group(1)), val)
    return e


def render(monkeypatch, zone, env, mock=False, clients_override=None, topology=None, existing=None,
           approvals=None):
    envs = filled(REAL)
    if topology:
        envs["zones"][zone]["metastore_topology"] = topology
    monkeypatch.setattr(gen, "load_environments", lambda: envs)
    monkeypatch.setattr(gen, "guard_host", lambda lz: None)
    monkeypatch.setattr(gen, "existing_clients", lambda lz: existing or {})
    monkeypatch.setattr(gen, "load_decommissions", lambda: approvals or set())
    if clients_override is not None:
        monkeypatch.setattr(gen, "load_clients", lambda: clients_override)
    b = Bundle(target=f"{zone}_{env}", variables={
        "zone": zone, "env": env, "mock": str(mock).lower(), "genie_mode": "always",
        "simulate_sources": "true" if env == "dev" else "false",
        "apply_client_grants": "false" if (env == "dev" or mock) else "true",
        "protect_data": "true" if env == "prod" else "false", "job_shard_size": "100",
        "alert_emails": "", "pause_schedule": "PAUSED"})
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
            assert s.name == "finance"
    # Same artefact set in every zone: pipelines + dashboards per client, two platform jobs.
    assert sorted(rs.pipelines) == sorted(f"cl_{k}_medallion" for k in keys)
    assert sorted(rs.jobs) == ["fp_build_shard_01", "fp_orchestrator"]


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


def test_mock_uses_schemas_with_namespace(monkeypatch):
    rs, envs = render(monkeypatch, "azure_cio", "dev", mock=True,
                      clients_override=[{**c, "zones": ["azure_cio"]} for c in gen.load_clients()])
    assert not rs.catalogs
    assert rs.schemas["cl_northwind_retail"].name == "azcio__northwind_retail"
    assert rs.schemas["cl_northwind_retail"].catalog_name == envs["mock"]["envs"]["dev"]["catalog"]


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
    assert sorted(rs.jobs) == ["fp_orchestrator"]
    iso = next(t for t in rs.jobs["fp_orchestrator"].tasks if t.task_key == "isolation_checks")
    assert [d.task_key for d in iso.depends_on] == ["platform_setup"]


@pytest.mark.parametrize("zone", ["aws_tfo", "client_example"])
def test_unconfigured_zone_is_refused(monkeypatch, zone):
    """Zones whose values are still <placeholders> cannot be deployed for real."""
    monkeypatch.setattr(gen, "guard_host", lambda lz: None)
    b = Bundle(target=f"{zone}_dev", variables={
        "zone": zone, "env": "dev", "mock": "false", "genie_mode": "always", "simulate_sources": "true",
        "apply_client_grants": "false", "protect_data": "false", "job_shard_size": "100",
        "alert_emails": "", "pause_schedule": "PAUSED"})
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
