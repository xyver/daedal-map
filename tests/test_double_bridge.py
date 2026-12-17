"""Exercise convert_reference with two isolated identity bridge partitions."""
import hashlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from mapmover.routes.mcp import router
from mapmover.runtime import external_reference_adapters as adapters
from mapmover.runtime import reference_exchange as exchange


# GLOBAL review examples. Only the test catalog treats the positive pairs as admitted.
BRA_GERS = "6dd0e3d7-b16a-4d38-bffd-9f7e17627b40"
PER = ("Q40942", "BRA-G114911670B2612452665424", "06a32ed0-a4b1-430a-9dfc-f33b809563fa")
SHAHRAK = ("Q2719010", "AFG-G112653393B10656178064549-G217698898B24017508247144",
           "c5710da4-77f0-4ac8-b361-ee8145881fc7")
WIKI = "wikidata"
GERS = "overture_gers"


@pytest.fixture
def paired_bridges(tmp_path, monkeypatch):
    wiki = adapters._adapter_from_catalog_record({
        "external_system": WIKI,
        "adapter": {"identifier_pattern": r"Q[1-9][0-9]*", "columns": {
            "external_id_column": "qid", "internal_id_column": "loc_id",
            "source_release_column": "wiki_date", "internal_release_column": "spine_vintage",
            "country_column": "iso3",
        }},
    })
    monkeypatch.setattr(adapters, "_catalog_adapters", lambda: {WIKI: wiki})
    monkeypatch.setattr(adapters, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(adapters, "is_cloud_mode", lambda: False)
    monkeypatch.setattr(exchange, "_catalog_crosswalks", lambda **kw: [])
    selected = {}
    monkeypatch.setattr(adapters, "admitted_bridge", lambda a: selected.get(a.system))
    for system, release, cases in [
        (WIKI, "2026-12-17", [("Q155", "BRA", "equivalent_identity"),
                              ("Q900000001", "BRA", "overlaps"),
                              ("Q900000002", "BRA-X", "equivalent_identity"),
                              ("Q900000003", "BRA-Y", "equivalent_identity")]),
        (GERS, "2026-12-16.0", [(BRA_GERS, "BRA", "equivalent_identity"),
                                ("00000000-0000-0000-0000-000000000001", "BRA-Y", "equivalent_identity")]),
    ]:
        adapter = adapters.get_external_adapter(system)
        cases.extend((qid if system == WIKI else gers, loc, "equivalent_identity")
                     for qid, loc, gers in (PER, SHAHRAK))
        rows = [{adapter.external_id_column: identifier, "loc_id": loc,
                 adapter.source_release_column: release, "spine_vintage": ("older" if system == GERS and loc == "BRA-Y" else "global_display_20261215"),
                 "iso3": loc[:3], "relationship_type": role, "is_primary": True,
                 "admin_level": loc.count("-"), "partition_id": system + "-" + loc[:3]}
                for identifier, loc, role in cases]
        path = tmp_path / (system + ".parquet")
        pq.write_table(pa.Table.from_pylist(rows), path)
        selected[system] = adapters.AdmittedExternalBridge(
            adapter, "test-" + system, release, (), {}, runtime_path=path.name,
            runtime_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    monkeypatch.setattr("mapmover.routes.mcp._live_tool_rate_limit_response", lambda *args, **kw: None)
    app = FastAPI()
    app.include_router(router)
    with TestClient(app) as client:
        def convert(source, value, target, iso3="BRA"):
            values = ({"items": [{"value": v} for v in value]} if isinstance(value, list)
                      else {"value": value})
            response = client.post("/mcp/geography", json={
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "convert_reference", "arguments": {
                    "from_system": source, **values, "to_system": target, "iso3": iso3,
                }},
            })
            response.raise_for_status()
            return response.json()["result"]["structuredContent"]
        yield convert


@pytest.mark.parametrize("source,value,target,expected", [
    (WIKI, "Q155", GERS, BRA_GERS), (GERS, BRA_GERS, WIKI, "Q155"),
])
def test_double_bridge_mcp(paired_bridges, source, value, target, expected):
    result = paired_bridges(source, value, target)
    assert result["ok"], result
    assert result["loc_id"] == result["from"]["resolved_loc_id"] == "BRA"
    edge, = [row for row in result["results"] if row["is_identity_equivalence"]]
    if target == WIKI:
        overlap, = [row for row in result["results"] if not row["is_identity_equivalence"]]
        assert overlap["role"] == "overlaps"
    assert (edge["system"], edge["value"]) == (target, expected)
    assert edge["is_identity_equivalence"]
    assert edge["source_release"] != result["from"]["source_release"]


def test_double_bridge_requires_source_equivalence_and_scope(paired_bridges):
    for value, scope in [("Q900000001", "BRA"), ("Q155", "DEU")]:
        result = paired_bridges(WIKI, value, GERS, scope)
        assert not result["ok"] and not result.get("results"), result


def test_double_bridge_miss_is_not_an_unknown_system(paired_bridges):
    result = paired_bridges(WIKI, "Q900000002", GERS)
    assert not result["ok"] and result["loc_id"] == "BRA-X", result
    assert result["error"]["code"] == "external_reference_not_found"


def test_double_bridge_independent_provider_editions(paired_bridges):
    request = dict(from_system=WIKI, value="Q155", to_system=GERS, iso3="BRA",
                   source_release="2026-12-17")
    single = exchange.convert_reference(**request)
    batch = exchange.convert_references_batch([request, dict(request, value="Q900000002")])
    assert single["ok"] and batch[0]["ok"]
    assert batch[0]["results"] == single["results"]
    assert single["results"][0]["source_release"] == "2026-12-16.0"
    assert batch[1]["error"]["code"] == "external_reference_not_found"
    assert not exchange.convert_reference(**dict(request, source_release="wrong"))["ok"]


@pytest.mark.parametrize("ids", [PER, SHAHRAK])
def test_global_subdivision_round_trip(paired_bridges, ids):
    qid, loc, gers = ids
    for source, value, target, expected in [(WIKI, qid, GERS, gers), (GERS, gers, WIKI, qid)]:
        result = paired_bridges(source, value, target, loc[:3])
        assert result["ok"] and result["loc_id"] == loc, result
        assert [row["value"] for row in result["results"]] == [expected]


def test_batch_respects_declared_country_without_hint(paired_bridges):
    request = dict(from_system=WIKI, value="Q155", to_system=GERS, iso3="DEU")
    result, = exchange.convert_references_batch([request])
    assert not result["ok"] and not result.get("results"), result

    blocked = paired_bridges(WIKI, ["Q155"], GERS, "DEU")
    assert blocked["converted_count"] == 0 and blocked["unconverted_count"] == 1
    mixed = paired_bridges(WIKI, ["Q155", PER[0], SHAHRAK[0]], GERS)
    assert mixed["converted_count"] == 2 and mixed["unconverted_count"] == 1


def test_double_bridge_does_not_cross_geometry_editions(paired_bridges):
    result = paired_bridges(WIKI, "Q900000003", GERS)
    assert not result["ok"] and result["loc_id"] == "BRA-Y"
    assert result["error"]["code"] == "external_reference_not_found"
