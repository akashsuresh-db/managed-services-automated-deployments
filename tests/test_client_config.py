"""CI gate: control file, landing zones, placement and mappings are consistent before any deploy."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src" / "pipelines"))

from fp_lib.contract_spec import CONTRACT_SPEC, DEFAULTED  # noqa: E402
from resources.generator import (load_clients, load_environments, load_source_types,  # noqa: E402
                                 placed_in, slug)

CLIENTS = load_clients()
SOURCES = load_source_types()
ENVS = load_environments()


def test_catalog_names_unique_and_valid():
    keys = [c["key"] for c in CLIENTS]
    assert len(keys) == len(set(keys))
    assert ENVS["platform"]["catalog"] not in keys, "a client may not be named like the platform catalog"


def test_slug():
    assert slug("Contoso Manufacturing") == "contoso_manufacturing"
    assert slug("  A&B Ltd. ") == "a_b_ltd"
    assert slug("3M") == "c_3m"


def test_zone_registry_complete():
    for z, v in ENVS["zones"].items():
        assert {"cloud", "tenant", "metastore_topology", "group_template", "envs"} <= set(v), z
        assert set(v["envs"]) == {"dev", "prod"}, z
        assert v["metastore_topology"] in ("separate", "shared"), z
        if v.get("b2b"):
            assert "{client}" in v["b2b_group_template"], z
        for env, e in v["envs"].items():
            assert {"host", "account_id", "metastore_id", "region", "warehouse_id", "storage_root"} <= set(e), (z, env)
            prefix = {"gcp": "gs://", "azure": "abfss://", "aws": "s3://"}[v["cloud"]]
            assert e["storage_root"].startswith(prefix), f"{z}/{env}: storage must be {prefix} on {v['cloud']}"
    assert set(ENVS["mock"]["namespace"]) == set(ENVS["zones"])
    assert len(set(ENVS["mock"]["namespace"].values())) == len(ENVS["zones"]), "mock namespaces must differ"


def test_one_target_per_zone_env():
    import yaml
    targets = yaml.safe_load((ROOT / "databricks.yml").read_text())["targets"]
    expected = {f"{z}_{e}" for z in ENVS["zones"] for e in ("dev", "prod")}
    assert set(targets) == expected
    for t, body in targets.items():
        z, e = t.rsplit("_", 1)
        assert body["variables"]["zone"] == z and body["variables"]["env"] == e, t


def test_every_client_lands_somewhere():
    for c in CLIENTS:
        assert any(placed_in(c, z, "dev") for z in ENVS["zones"]), c["key"]


def test_staged_release_keeps_client_out_of_prod():
    c = {"zones": ["gcp_tfo"], "release": "dev"}
    assert placed_in(c, "gcp_tfo", "dev") and not placed_in(c, "gcp_tfo", "prod")


@pytest.mark.parametrize("st", sorted(SOURCES))
def test_source_type_bronze_module_exists(st):
    assert (ROOT / "src/pipelines" / SOURCES[st]["bronze_module"]).is_file()


@pytest.mark.parametrize("c", CLIENTS, ids=lambda c: c["key"])
def test_mapping_covers_contract(c):
    for entity in c["entities"]:
        if entity in c["conform"]:
            assert (ROOT / "src/pipelines/silver" / c["conform"][entity]).is_file()
            continue
        spec = c["mapping_doc"].get(entity)
        assert spec, f"{c['key']}: no mapping for licensed entity {entity}"
        required = {n for n, _, _ in CONTRACT_SPEC[entity]} - DEFAULTED
        missing = required - set(spec["columns"])
        assert not missing, f"{c['key']}.{entity}: mapping misses contract columns {missing}"
        extra = set(spec["columns"]) - {n for n, _, _ in CONTRACT_SPEC[entity]}
        assert not extra, f"{c['key']}.{entity}: mapping has non-contract columns {extra}"


@pytest.mark.parametrize("c", CLIENTS, ids=lambda c: c["key"])
def test_lakeflow_connect_block_complete(c):
    conn = c.get("connection")
    if conn:
        assert {"name", "source_catalog", "source_schema", "tables"} <= set(conn)
        assert set(c["entities"]) <= set(conn["tables"])


def test_add_client_inserts_before_decommission(tmp_path, monkeypatch):
    """add_client.py must keep the new entry inside `clients:` (file stays valid YAML)."""
    import shutil, subprocess, sys
    from pathlib import Path
    import yaml
    root = Path(__file__).resolve().parent.parent
    work = tmp_path / "repo"
    shutil.copytree(root, work, ignore=shutil.ignore_patterns(".venv", ".git", ".databricks"))
    subprocess.run([sys.executable, "scripts/add_client.py", "--name", "Litware Bank",
                    "--source-type", "sql_server"], cwd=work, check=True)
    doc = yaml.safe_load((work / "config/clients.yml").read_text())
    assert doc["clients"][-1]["name"] == "Litware Bank"
    assert doc["clients"][-1]["release"] == "dev"
    assert (work / "config/mappings/litware_bank.yml").exists()


def test_deploy_inputs_resolve_every_zone():
    """`--cloud/--tenant` pick exactly one zone for every zone in the registry."""
    pairs = [(v["cloud"], v["tenant"]) for v in ENVS["zones"].values()]
    assert len(pairs) == len(set(pairs)), "cloud x tenant must be unique per zone"
