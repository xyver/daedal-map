"""Exercise combined discovery through the public contracts, without external services."""
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator

from contracts.mcp_catalog_directory import directory, validate_filters
from mapmover.mcp_facade_catalog import _facade_tools, hosted_pack_access
from mapmover.routes import mcp, system


def window(country, level, year):
    return {"coverage_contract": {"countries": [country], "geographic_levels": [level]},
            "temporal_start": year, "temporal_end": year}


def pack(name="population", **kwargs):
    return {"pack_id": name, "pack_name": name.title(), "paid_data_calls": False,
            "material_policy": {"permission": "paid", "hosted_access": {"publication_ready": True}},
            "scopes": ["USA"], "coverage_windows": [window("USA", 2, 1995), window("USA", 3, 2020)],
            "topic_tags": ["population"], "metric_ids": ["total_population"],
            "download": {"available": False}, **kwargs}


def remote():
    return pack("weather", access_mode="remote", provider="example", source_release="2025",
                remote_access={"limits": {"max_months": 12}, "geographic_methods": ["direct", "verified_alias"],
                               "loc_id_coverage": [{"scope": "GLOBAL", "admin_levels": [0, 1, 2]},
                                                   {"scope": "USA", "admin_levels": [3]}]},
                temporal_coverage={"start": "1990-01", "end": "2024-12", "granularity": "monthly"})


def test_disaster_task_matches_catalog_event_profiles():
    events = pack("wildfires", data_types=["events"])
    selected = directory([pack(), events], {"topic": "disasters"}, hosted_pack_access)
    assert [row["pack_id"] for row in selected["packs"]] == ["wildfires"]


def test_intersect_filters_without_combining_unrelated_sources():
    args = dict(country="USA", start=1995, end=1995, geographic_level=3, topic="Population")
    assert not directory([pack()], args, hosted_pack_access)["packs"]
    args.update(start=2020, end=2020)
    selected = directory([pack()], args, hosted_pack_access)["packs"][0]
    assert selected["geographic_levels"] == [3]
    assert selected["download_available"] is False
    assert selected["metric_count"] == 1
    assert not directory([remote()], dict(country="CAN", geographic_level=3), hosted_pack_access)["packs"]
    assert not directory([remote()], dict(start="2025-01-01"), hosted_pack_access)["packs"]
    assert directory([remote()], dict(start="2024-12-31"), hosted_pack_access)["pack_count"] == 1


@pytest.mark.parametrize("invalid", [
    {"country": "US"}, {"country": "CAN", "loc_id": "USA-CO"}, {"topic": []},
    {"geographic_level": True}, {"delivery": "live"}, {"start": "2024-02-31"},
    {"start": 2015, "end": 1995}, {"catalog": "geometry", "topic": "income"},
])
def test_reject_ambiguous_filters(invalid):
    with pytest.raises(ValueError):
        validate_filters({"catalog": "data", **invalid})


@pytest.fixture
def client(monkeypatch):
    app = FastAPI()
    app.include_router(mcp.router)
    app.include_router(system.router)
    catalog = {"packs": [pack(), remote()]}
    monkeypatch.setattr(mcp, "load_api_catalog", lambda: catalog)
    monkeypatch.setattr("mapmover.data_loading.load_api_catalog", lambda: catalog)
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity", lambda loc: {"admin_level": 1})
    monkeypatch.setattr("mapmover.runtime.external_reference_adapters.administrative_loc_id_aliases",
                        lambda ids: {"USA-CO": "USA-G123"})
    monkeypatch.setattr(mcp, "_live_tool_rate_limit_response", lambda *args, **kwargs: None)
    with TestClient(app) as test_client:
        yield test_client


def call(client, name, arguments, path="/mcp/free"):
    response = client.post(path, headers={"MCP-Protocol-Version": "2025-06-18"},
                           json={"jsonrpc": "2.0", "id": 7, "method": "tools/call",
                                 "params": {"name": name, "arguments": arguments}})
    return response.json()["result"]["structuredContent"]


def test_location_projections_match_across_http_and_mcp(client):
    args = {"loc_id": "USA-CO", "start": 1995, "end": 1995}
    listing = call(client, "get_catalog", {"catalog": "data", **args})
    http = client.get("/api/v1/catalog", params=args).json()
    for result in (listing, http):
        stored, climate = result["packs"]
        assert stored["join"]["method"] == "descendants"
        assert climate["join"] == {"method": "verified_alias", "loc_id": "USA-G123"}
        assert climate["remote_limits"] == {"max_months": 12}
        assert climate["hosted_access"]["get_data"] == "free"
    assert client.get("/api/v1/catalog?geographic_level=bad").status_code == 400
    assert client.get("/api/v1/catalog?delivery=remote").json()["pack_count"] == 1


def test_joins_never_assume_aliases_or_remote_descendants():
    args = {"loc_id": "USA-CO"}
    location = {"loc_id": "USA-CO", "admin_level": 1}
    def method(row):
        return directory([row], args, hosted_pack_access, location)["packs"][0]["join"]["method"]
    assert method(remote()) == "crosswalk_required"
    assert method(pack(coverage_windows=[window("USA", 1, 2020)])) == "direct"
    row = remote()
    row["remote_access"]["geographic_methods"] = ["direct"]
    location["alias"] = "USA-G123"
    assert method(row) == "crosswalk_required"


def test_unified_bridges_select_execution_path(client):
    with patch("mapmover.runtime.bridge_mcp.admitted_external_adapters", return_value=[]):
        assert call(client, "list_bridges", {"type": "identity"})["bridges"] == []
        for path in ("/mcp/free", "/mcp/bridges"):
            listing = call(client, "list_bridges", {"type": "remote_data"}, path)
            bridge, = listing["bridges"]
            assert bridge["type"] == "remote_data" and bridge["execution_tool"] == "get_data"
            assert bridge["next_step"]["arguments"] == {"pack_id": "weather"}
            assert ("endpoint" in bridge["next_step"]) == (path == "/mcp/bridges")
            assert bridge["source_release"] == "2025"


def test_event_tool_is_stable_and_free_execution_is_checked(client):
    combined = {tool["name"] for tool in _facade_tools(None)}
    free = {tool["name"]: tool for tool in _facade_tools("free")}
    assert set(free) == combined and "get_event" in free
    args = free["get_event"]["inputSchema"]["examples"][0]
    Draft202012Validator(free["get_event"]["inputSchema"]).validate(args)
    with patch.object(mcp, "_api_catalog_pack", return_value=pack(data_types=["events"], paid_data_calls=True)), \
         patch.dict("os.environ", {"DAEDALMAP_ACCESS_POLICY_JSON": '{"mode":"enforce"}'}), \
         patch.object(mcp, "_execute_get_event_tool") as execute:
        result = call(client, "get_event", args)
        assert result["error"]["code"] == "free_pack_required"
        execute.assert_not_called()


def test_http_guide_tracks_operator_changes_with_cached_catalog(monkeypatch):
    from mapmover import data_loading
    import time

    monkeypatch.setattr(data_loading, "_api_guide_cache", {"commercial_access": {"modes": ["wallet_pay"]}})
    monkeypatch.setattr(data_loading, "_api_guide_cache_time", time.time())
    monkeypatch.setattr(data_loading, "load_api_catalog", lambda: {"packs": [pack(paid_data_calls=True)]})
    for mode, key in (("enforce", "paid_pack_ids"), ("launch_free", "free_pack_ids")):
        monkeypatch.setenv("DAEDALMAP_ACCESS_POLICY_JSON", '{"mode":"' + mode + '"}')
        guide = data_loading.load_api_guide()
        assert guide["commercial_access"][key] == ["population"]
        assert guide["commercial_access"]["required_for_some_data_calls"] == (mode == "enforce")
        assert guide["commercial_access"]["modes"] == ["account_credit"]
        assert "loc_id" in guide["catalog_discovery"]["filters"]
