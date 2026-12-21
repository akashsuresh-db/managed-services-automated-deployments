"""
CI gate mandated by the Secure by Design policy (client data protection in Unity Catalog).
A pull request cannot merge when:
  * a client table does not have exactly one declared client column, or that column is
    not in the table's contract;
  * a table has several client-like columns and does not declare which one filters;
  * a table the pipeline creates is not declared (non-client tables must say `open` or
    `closed` explicitly);
  * a release or tag value is not an allowed governed-tag value;
  * a gold metric view (shared or client-overridden) is not a valid, self-consistent definition.
"""
import re
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src" / "pipelines"))

from fp_lib.contract_spec import CLIENT_COLUMN, CONTRACT_SPEC, SYSTEM_COLUMNS_SPEC  # noqa: E402
from resources.generator import ALL_ENTITIES, load_clients, load_release, metric_view_definition  # noqa: E402

REL = load_release()
TAGS = REL["governed_tags"]
RELEASE_VALUES = set(TAGS["release_status"]) | {"closed"}
CLIENT_LIKE = re.compile(r"(^|_)(client|customer|tenant)(_|$)")


def silver_columns(table: str) -> list[str]:
    entity = table.removeprefix("silver_")
    return [n for n, _, _ in CONTRACT_SPEC[entity]] + [n for n, _, _ in SYSTEM_COLUMNS_SPEC]


def test_governed_tag_values_match_policy():
    assert TAGS["client_scope"] == ["client_id"]
    assert set(TAGS["release_status"]) == {"client_rls", "open", "support"}
    assert REL["client_column"] == CLIENT_COLUMN


def test_every_pipeline_table_is_declared():
    expected = {f"{layer}_{e}" for layer in ("bronze", "silver", "lfc") for e in ALL_ENTITIES}
    assert set(REL["tables"]) == expected, "add new pipeline tables to config/release.yml in the same PR"


@pytest.mark.parametrize("table", sorted(REL["tables"]))
def test_release_value_is_explicit_and_allowed(table):
    spec = REL["tables"][table]
    assert "release" in spec, f"{table}: release must be declared explicitly"
    assert spec["release"] in RELEASE_VALUES, f"{table}: {spec['release']!r} is not an allowed value"
    assert spec["release"] != "support", "support is set on the support schema by IaC, not per table"


@pytest.mark.parametrize("table", sorted(t for t, s in REL["tables"].items() if s["release"] == "client_rls"))
def test_client_table_has_exactly_one_client_column(table):
    spec = REL["tables"][table]
    cols = silver_columns(table)
    assert isinstance(spec.get("client_column"), str), f"{table}: declare exactly one client_column"
    assert cols.count(spec["client_column"]) == 1, f"{table}: {spec['client_column']} must exist once"
    like = [c for c in cols if CLIENT_LIKE.search(c)]
    assert like == [spec["client_column"]] or "client_column" in spec, (
        f"{table}: several client-like columns {like}; declare the filter column")


@pytest.mark.parametrize("table", sorted(t for t, s in REL["tables"].items() if s["release"] == "open"))
def test_open_tables_have_no_client_column(table):
    assert not [c for c in silver_columns(table) if CLIENT_LIKE.search(c)], f"{table} holds client rows: use client_rls"


@pytest.mark.parametrize("view", sorted(REL["metric_views"]))
def test_metric_view_is_open_over_a_released_client_table(view):
    spec = REL["metric_views"][view]
    assert spec["release"] == "open"
    assert REL["tables"][spec["source"]]["release"] == "client_rls", "metric views read released client tables only"
    assert (ROOT / "src" / "metric_views" / f"{view}.yml").is_file()


def _check_definition(body: dict, label: str):
    assert body["version"] == 1.1, label
    names = [m["name"] for m in body["measures"]] + [d["name"] for d in body["dimensions"]]
    assert len(names) == len(set(names)), f"{label}: duplicate measure/dimension names"
    measures = {m["name"] for m in body["measures"]}
    for m in body["measures"]:
        for ref in re.findall(r"MEASURE\((\w+)\)", m["expr"]):
            assert ref in measures, f"{label}.{m['name']}: MEASURE({ref}) is not defined"
    for d in body["dimensions"]:
        assert "MEASURE(" not in d["expr"], f"{label}.{d['name']}: dimensions cannot use measures"


@pytest.mark.parametrize("view", sorted(REL["metric_views"]))
def test_shared_metric_view_definition(view):
    _check_definition(metric_view_definition(view, None, "c.s.t"), view)


@pytest.mark.parametrize("c", [c for c in load_clients() if c["metrics"]], ids=lambda c: c["key"])
def test_client_metric_overrides(c):
    for view, overrides in c["metrics"].items():
        body = metric_view_definition(view, overrides, "c.s.t")
        _check_definition(body, f"{c['key']}.{view}")
        shared = {m["name"] for m in yaml.safe_load((ROOT / "src/metric_views" / f"{view}.yml").read_text())["measures"]}
        assert shared <= {m["name"] for m in body["measures"]}, "an override never removes a shared KPI"
