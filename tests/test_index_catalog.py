"""Offline catalog and MCP discovery checks for published place-to-source indexes."""
import json

import pytest

from contracts.mcp_catalog_directory import directory
from contracts.mcp_discovery import mcp_full_pack_detail, mcp_pack_metric_detail
from mapmover import data_loading as data
from mapmover.mcp_facade_catalog import hosted_pack_access
from mapmover.runtime import index_catalog as indexes
from mapmover.runtime.catalog_directory import remote_bridges


def selector(key):
    return dict(published=True, pack_id=key, pack_version="1.0.0", geometry_version="1.3.0",
                revision="upstream-release", files=["provider-specific"], build_id="example",
                citation="Example provider", global_manifest="a" * 64,
                objects={k: "b" * 64 for k in ["source", *"0123456789abcdef"]})


@pytest.fixture(autouse=True)
def clear_selectors():
    indexes._selection.cache_clear()
    yield
    indexes._selection.cache_clear()


def test_published_lane_only_and_bounded_reads(monkeypatch):
    monkeypatch.setattr(indexes, "get_data_plane_mode", lambda: "cloud")
    monkeypatch.setenv("DAEDALMAP_INDEX_ROOT", "do-not-read")
    calls = []

    def fetch(key, *, lane):
        calls.append((key, lane))
        if "/currency/" in key:
            return selector("currency_fx")
        if "/cmip6/" in key:
            return dict(selector("cmip6"), published=False)
        raise FileNotFoundError(key)

    monkeypatch.setattr(indexes, "read_artifact_json", fetch)
    assert indexes.active("currency") is None
    for _ in range(2):
        catalog = indexes.add_remote_catalog({"packs": [], "sources": []})
        assert [p["pack_id"] for p in catalog["packs"]] == ["currency_fx"]
        assert indexes.active("currency_fx")["files"] == ["provider-specific"]
    assert calls == [(f"{indexes.ROOT}/{owner}/index.json", "published") for owner in indexes.OWNERS.values()]


def test_legacy_currency_and_name_collisions(monkeypatch):
    monkeypatch.setattr(indexes, "active", selector)
    old = {"pack_id": "currency", "source_ids": ["daily"]}
    catalog = {"packs": [old], "sources": [{"source_id": "cmip6", "pack_id": "other"}]}
    projected = indexes.add_remote_catalog(catalog)
    assert projected["packs"][0] == old
    assert [p["pack_id"] for p in projected["packs"]] == ["currency", "currency_fx", "global_building_atlas"]
    assert projected == indexes.add_remote_catalog(projected)
    assert catalog["packs"] == [old]


def test_selector_validation_and_local_opt_in(tmp_path, monkeypatch):
    monkeypatch.setattr(indexes, "get_data_plane_mode", lambda: "local")
    monkeypatch.delenv("DAEDALMAP_INDEX_ROOT", raising=False)
    assert indexes.active("currency_fx") is None
    monkeypatch.setenv("DAEDALMAP_INDEX_ROOT", str(tmp_path))
    path = tmp_path / indexes.ROOT / "currency/index.json"
    path.parent.mkdir(parents=True)
    for wrong in ({"published": 1}, {"pack_id": "currency"}, {"geometry_version": "1.2.0"},
                  {"pack_version": "0.9.0"}, {"revision": None}, {"objects": {"source": "b" * 64}},
                  {"global_manifest": False}):
        path.write_text(json.dumps(dict(selector("currency_fx"), **wrong)), encoding="utf-8")
        indexes._selection.cache_clear()
        assert indexes.active("currency_fx") is None


def test_full_api_mcp_discovery(monkeypatch):
    monkeypatch.setattr(indexes, "active", selector)
    catalog = indexes.add_remote_catalog({"packs": [], "sources": []})
    monkeypatch.setattr(data, "_load_agent_api_catalog", lambda: catalog)
    monkeypatch.setattr(data, "_load_json_from_runtime_or_s3", lambda *a, **k: {})
    monkeypatch.setattr(data, "load_source_metadata", lambda *_: None)
    for cache in ("_api_pack_cache", "_api_pack_cache_time", "_api_pack_missing_time"):
        monkeypatch.setattr(data, cache, {})
    merged = data._hydrate_api_catalog_payload(data._merge_api_catalog_with_published({}))
    monkeypatch.setattr(data, "load_api_catalog", lambda: merged)
    cards = directory(merged["packs"], {"delivery": "remote"}, hosted_pack_access)["packs"]
    assert {card["pack_id"] for card in cards} == set(indexes.OWNERS)
    bridges = list(remote_bridges(merged["packs"], has_data_tools=True, facade="free"))
    assert len(bridges) == 3
    for bridge in bridges:
        assert bridge["hosted_access"]["get_data"] == "free"
        assert bridge["remote_limits"]["runtime_max_rows"] == 100
        assert bridge["source_release"] == "upstream-release"
        key = bridge["pack_id"]
        payload = data.load_api_pack_detail(key)
        detail = mcp_full_pack_detail(payload, catalog="data")
        assert "download_url" not in detail
        assert detail["next_step"]["tool"] == "get_data"
        args = detail["next_step"]["arguments"]
        assert args["source_id"] == key
        assert args["filters"]["region_ids"]
        metric = mcp_pack_metric_detail(payload, metric_ids=args["metrics"])
        assert "error" not in metric
        assert detail["source_count"] == 1
        assert detail["metric_count"] == (2 if key == "currency_fx" else 1)
    assert directory(merged["packs"], {"topic": "projections", "start": "2010-01-01",
                                        "end": "2010-12-31"}, hosted_pack_access)["packs"] == []


def test_free_facade_examples_and_alias_coverage(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from jsonschema import Draft202012Validator
    from contracts.mcp_data_contract import data_tool_output_schema
    from mapmover import mcp_facade_catalog
    from mapmover.routes import mcp
    from mapmover.runtime import place_indexes

    def lookup(root, owner, pin):
        if pin == "a" * 64:
            return {"currency": {"periods": {"CAN": [{"start": "", "end": "", "code": "CAD"}],
                                             "PAN": [{"code": c, "start": "", "end": ""} for c in ("PAB", "USD")]}},
                    "cmip6": {"model": "CESM2", "member": "r1i1p1f1", "calendar": "noleap",
                              "runs": {"ssp245": dict(chunks=[1, 2, 2], itemsize=4, url="example", license="test")}},
                    "global_building_atlas": dict(source="example", revision="test", component="polygons",
                                                  terms="test", tiles=[dict(path=str(i), bytes=12) for i in range(2)])}[owner]
        indices = [[3, 4], [3, 5]] if owner == "cmip6" else [0, 1]
        return {"CAN": ["CAN", []], "PAN": ["PAN", []], "USA-CO": ["USA-G166186276B35012827062242", indices]}

    def selected(key):
        item = selector(key)
        item["objects"]["source"] = "a" * 64
        return item

    monkeypatch.setattr(place_indexes, "active", selected)
    monkeypatch.setattr(place_indexes, "_object", lookup)
    monkeypatch.setenv("DAEDALMAP_INDEX_ROOT", "mock-freeze")

    monkeypatch.setattr(indexes, "active", selector)
    catalog = indexes.add_remote_catalog({"packs": [], "sources": []})
    monkeypatch.setattr(data, "_load_agent_api_catalog", lambda: catalog)
    monkeypatch.setattr(data, "_load_json_from_runtime_or_s3", lambda *a, **k: {})
    monkeypatch.setattr(data, "load_source_metadata", lambda *_: None)
    for cache in ("_api_pack_cache", "_api_pack_cache_time", "_api_pack_missing_time"):
        monkeypatch.setattr(data, cache, {})
    merged = data._hydrate_api_catalog_payload(data._merge_api_catalog_with_published({}))
    for module in (data, mcp, mcp_facade_catalog):
        monkeypatch.setattr(module, "load_api_catalog", lambda: merged)
    monkeypatch.setattr(mcp, "_live_tool_rate_limit_response", lambda *a, **k: None)
    monkeypatch.setattr(mcp, "load_source_metadata", lambda *_: None)
    app = FastAPI()
    app.include_router(mcp.router)
    client = TestClient(app)

    def call(name, expected_error=None, **args):
        response = client.post("/mcp/free", headers={"MCP-Protocol-Version": "2025-06-18"},
                               json={"jsonrpc": "2.0", "method": "tools/call", "id": "index",
                                     "params": {"name": name, "arguments": args}})
        payload = response.json()["result"]["structuredContent"]
        if expected_error:
            assert payload["error"]["code"] == expected_error, payload
            return payload["error"]
        assert "error" not in payload, payload
        if name != "list_bridges":
            Draft202012Validator(data_tool_output_schema(name)).validate(payload)
        return payload

    assert set(indexes.OWNERS) <= mcp_facade_catalog._free_pack_ids()
    assert {b["system"] for b in call("list_bridges", type="remote_data")["bridges"]} == set(indexes.OWNERS)
    assert {b["system"]: b["execution_type"] for b in call("list_bridges", type="remote_data")["bridges"]} == indexes.EXECUTION
    choice = call("get_data", expected_error="currency_selection_required",
                  pack_id="currency_fx", source_id="currency_fx", metrics=["exchange_rate"],
                  filters={"region_ids": ["PAN"], "time": {"value": "2024-01-05"}})
    assert choice["details"]["valid_choices"] == ["PAB", "USD"]
    call("get_data", expected_error="unsupported_geography", pack_id="cmip6", source_id="cmip6",
         metrics=["tas"], filters={"region_ids": ["USA-XX"]})
    for key in indexes.OWNERS:
        full = call("get_pack", pack_id=key)
        assert full["execution_type"] == indexes.EXECUTION[key]
        assert full["remote_limits"]["effective_max_rows"] == 100
        assert full["download_available"] is False
        assert mcp._get_data_input_error(full["next_step"]["arguments"]) is None
        if key == "global_building_atlas":
            default_args = full["next_step"]["arguments"].copy()
            assert default_args.pop("limit") == full["remote_limits"]["default_rows"] == 5
            assert call("get_data", **default_args)["limit"] == 5
        arguments = dict(full["next_step"]["arguments"], limit=1)
        first = call("get_data", **arguments)
        if key == "cmip6":
            assert first["guidance"]["action"] == "read_zarr"
            assert "Transfer size is unknown" in first["guidance"]["message"]
            assert "273.15" in first["next_step"]["instructions"]
        if key == "global_building_atlas":
            assert first["geometry"]["boundary"]["access"] == "requires_authorized_artifact"
            assert "independent clip" in first["next_step"]["instructions"]
            assert "Assign EPSG:3857" in first["next_step"]["instructions"]
        assert first["execution_type"] == full["execution_type"]
        assert first["item_count"] == 1
        if key == "currency_fx":
            assert first["rows"][0]["currency_code"] == "CAD"
        else:
            assert first["rows"] == [] and first["next_offset"] == 1
            assert first["geometry"]["relationship"] == "verified_alias"
            second = call("get_data", **arguments, offset=first["next_offset"])
            assert second["next_step"]["items"] != first["next_step"]["items"]
            assert second["next_offset"] is None and not second["truncated"]
        for example in data.load_api_pack_detail(key)["example_queries"]:
            assert mcp._get_data_input_error(example) is None
            detail = call("get_pack", pack_id=key, metrics=example["metrics"])
            assert detail["next_step"]["tool"] == "get_data"
            metric = detail["metrics"][0]["occurrences"][0]
            if key == "currency_fx":
                assert metric["equals_fields"] == (["base", "currency"] if example["metrics"] == ["exchange_rate"] else [])
            else:
                assert metric["retrieval_mode"] == "index_only"
    location = {"loc_id": "USA-CO", "admin_level": 1, "alias": "USA-G166186276B35012827062242"}
    records = directory(merged["packs"], {"loc_id": "USA-CO"}, hosted_pack_access, location)["packs"]
    assert len(records) == 3
    assert all(r["join"] == {"method": "verified_alias", "loc_id": location["alias"]} for r in records)



def test_public_citations_separate_internal_rights_review():
    for key in indexes.OWNERS:
        data = dict(selector(key), license="Private review", citation="Private review")
        pack, _ = indexes._records(key, data)
        assert pack["license"] == indexes._profile(key)["license"]
        assert pack["attribution_text"] == indexes.public_citation(key, data)
        assert "Private review" not in str(pack)
        assert indexes.public_citation(key, selector(key)) == "Example provider"
