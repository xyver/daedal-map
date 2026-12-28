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
    {"view": "overview"}, {"view": "bad", "loc_id": "USA-CO"},
    {"catalog": "geometry", "view": "full"},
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


@pytest.mark.parametrize("path", ["/mcp/free/research", "/mcp/research"])
def test_research_browse_keeps_access_and_explicit_full_view(client, path):
    brief = call(client, "get_catalog", {"catalog": "data"}, path)
    schema = next(t["outputSchema"] for t in _facade_tools(path.removeprefix("/mcp/"))
                  if t["name"] == "get_catalog")
    Draft202012Validator(schema).validate(brief)
    full = call(client, "get_catalog", brief["full_catalog_arguments"], path)
    assert brief["pack_count"] == full["pack_count"] == 2
    assert [row["retrieval"] for row in brief["packs"]] == ["direct data", "live data"]
    assert [row["retrieval"] for row in full["packs"]] == ["direct data", "live data"]
    assert "retrieval" not in call(client, "get_catalog", {"catalog": "data"})["packs"][0]
    for short, row in zip(brief["packs"], full["packs"], strict=True):
        assert "description" not in short and "description" in row
        for key in ("pack_id", "name", "delivery", "hosted_access", "license", "licenses",
                    "remote_limits", "provider", "download_available"):
            assert short.get(key) == row.get(key)
    filtered = call(client, "get_catalog", {"catalog": "data", "topic": "population"}, path)
    assert "description" in filtered["packs"][0]
    assert "description" in call(client, "get_catalog", {"catalog": "data"})["packs"][0]


def test_retrieval_uses_execution_type_and_access(client, monkeypatch):
    rows = [remote() | {"pack_id": key, "execution_type": kind}
            for key, kind in [("a", "cell_index"), ("b", "file_index"), ("c", "remote_fetch")]]
    monkeypatch.setattr(mcp, "load_api_catalog", lambda: {"packs": rows})
    monkeypatch.setattr(mcp, "hosted_pack_access", lambda row, facade=None: {
        "get_data": "free" if row["pack_id"] != "c" else "blocked"})
    for args in ({}, {"loc_id": "USA-CO", "view": "overview"}):
        listing = call(client, "get_catalog", {"catalog": "data", **args}, "/mcp/free/research")
        assert {row["pack_id"]: row["retrieval"] for row in listing["packs"]} == {
            "a": "retrieval plan", "b": "download links"}
    listing = call(client, "get_catalog", {"catalog": "data"}, "/mcp/research")
    assert {row["pack_id"]: row["retrieval"] for row in listing["packs"]}["c"] == "restricted"


def test_empty_catalog_search_is_success_without_retry(client):
    result = call(client, "get_catalog", {"catalog": "data", "topic": "absent-topic"}, "/mcp/free/research")
    assert result["ok"] and not result["packs"]
    assert result["guidance"]["action"] == "review_filters"
    assert "retry_after" not in result


def test_brief_catalog_preserves_restricted_pack_terms():
    row = pack("limited", material_policy={"licenses": ["Permission required"]},
               download={"available": True, "selection_url": "https://example.org/select"})
    access = {"get_data": "blocked", "reason": "permission_required"}
    item = directory([row], {}, lambda _: access, brief=True)["packs"][0]
    assert item["licenses"] == ["Permission required"]
    assert item["hosted_access"] == access
    assert item["download_selection_url"] == "https://example.org/select"


def test_location_projections_match_across_http_and_mcp(client):
    args = {"loc_id": "USA-CO", "start": 1995, "end": 1995}
    listing = call(client, "get_catalog", {"catalog": "data", **args})
    http = client.get("/api/v1/catalog", params=args).json()
    for result in (listing, http):
        assert result["join_summary"] == {"descendants": 1, "verified_alias": 1}
        stored, climate = result["packs"]
        assert stored["join"]["method"] == "descendants"
        assert climate["join"] == {"method": "verified_alias", "loc_id": "USA-G123"}
        assert climate["remote_limits"] == {"max_months": 12}
        assert climate["hosted_access"]["get_data"] == "free"
    assert client.get("/api/v1/catalog?geographic_level=bad").status_code == 400
    assert client.get("/api/v1/catalog?delivery=remote").json()["pack_count"] == 1


def test_overview_keeps_verified_alias_and_separates_descendants(client):
    args = {"view": "overview", "loc_id": "USA-CO", "start": "1995", "end": "1995"}
    listing = call(client, "get_catalog", {"catalog": "data", **args})
    http = client.get("/api/v1/catalog", params=args).json()
    for result in (listing, http):
        assert result["candidate_count"] == 2
        assert result["pack_count"] == result["joinable_candidate_count"] == 1
        assert result["packs"][0]["join"] == {"method": "verified_alias", "loc_id": "USA-G123"}
        assert result["packs"][0]["hosted_access"]["get_data"] == "free"
        assert "coverage_windows" not in result["packs"][0]
        assert result["full_catalog_arguments"] == {**args, "catalog": "data", "view": "full"}
    full = call(client, "get_catalog", listing["full_catalog_arguments"])
    assert full["pack_count"] == 2
    assert client.get("/api/v1/catalog?view=overview").status_code == 400


def test_overview_large_catalog_preserves_terms_and_samples_subjects():
    rows = [pack(f"pack{i:03}", category="Population" if i < 199 else "Weather",
                 material_policy={"licenses": ["Example licence"]}) for i in range(200)]
    args = {"loc_id": "USA-CO-031", "view": "overview"}
    location = {"loc_id": args["loc_id"], "admin_level": 2}
    result = directory(rows, args, hosted_pack_access, location)
    assert result["joinable_candidate_count"] == result["candidate_count"] == 200
    assert result["coverage_status"] == "candidate_joins"
    assert result["coverage_evidence"] == {"observations_checked": False, "direct_coverage": "candidate"}
    assert result["subject_counts"] == {"Population": 199, "Weather": 1}
    assert result["pack_count"] == len(result["packs"]) == 6
    assert {p["category"] for p in result["packs"]} == {"Population", "Weather"}
    assert all(p["licenses"] == ["Example licence"] for p in result["packs"])
    assert result == directory(reversed(rows), args, hosted_pack_access, location)
    empty = directory(rows, {**args, "topic": "nonexistent"}, hosted_pack_access, location)
    assert empty["candidate_count"] == 0 and empty["packs"] == []
    assert empty["coverage_status"] == "no_catalog_match"
    assert empty["coverage_evidence"]["direct_coverage"] == "unknown"
    assert "No catalog entry matched" in empty["coverage_note"]


def test_bridge_outage_only_affects_joins_that_need_the_bridge():
    location = {"loc_id": "USA-CO", "admin_level": 1, "alias_status": "unavailable"}
    args = {"loc_id": "USA-CO", "view": "overview"}
    remote_only = directory([remote()], args, hosted_pack_access, location)
    assert remote_only["coverage_status"] == "coverage_unverified"
    assert remote_only["join_summary"] == {"unverified": 1}
    state = pack("state", coverage_windows=[window("USA", 1, 2020)])
    mixed = directory([remote(), state], args, hosted_pack_access, location)
    assert mixed["join_summary"] == {"direct": 1, "unverified": 1}
    assert [p["pack_id"] for p in mixed["packs"]] == ["state"]


def test_wrong_level_and_unverified_coverage_are_distinct():
    args = {"loc_id": "USA-CO", "view": "overview"}
    location = {"loc_id": "USA-CO", "admin_level": 1}
    mismatch = directory([pack()], args, hosted_pack_access, location)
    assert mismatch["coverage_status"] == "geography_mismatch"
    assert mismatch["join_summary"] == {"descendants": 1}
    uncertain = directory([pack(coverage_windows=[{"coverage_contract": {}}])], args,
                          hosted_pack_access, location)
    assert uncertain["coverage_status"] == "coverage_unverified"


@pytest.mark.parametrize("listed,code", [(True, "pack_detail_unavailable"), (False, "pack_not_found")])
def test_pack_detail_error_respects_catalog_evidence(client, monkeypatch, listed, code):
    monkeypatch.setattr(mcp, "load_api_pack_detail", lambda *a, **kw: None)
    monkeypatch.setattr(mcp, "_api_catalog_pack", lambda _: pack() if listed else None)
    monkeypatch.setattr("mapmover.runtime.reference_exchange.geography_directory", lambda: {"families": []})
    out = call(client, "get_pack", {"pack_id": "population"})
    assert out["error"]["code"] == code
    assert out["next_step"]["tool"] == "get_catalog"


def test_place_overview_suggests_filtered_levels_without_claiming_a_join(client, monkeypatch):
    monkeypatch.setattr("mapmover.runtime.loc_id_graph_info.graph_info_items",
                        lambda *a, **kw: [{"connections": []}])
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity",
                        lambda _: {"family": "place_or_municipality", "name": "Example"})
    rows = [pack(f"level{i}", coverage_windows=[window("USA", i, 2020)]) for i in (0, 4, 1)]
    rows.append(pack("multiple", coverage_windows=[window("USA", i, 2020) for i in (1, 4)]))
    monkeypatch.setattr(mcp, "load_api_catalog", lambda: {"packs": rows})
    args = {"catalog": "data", "loc_id": "USA-CO-PLACE-20000", "view": "overview"}
    overview = call(client, "get_catalog", args)
    assert overview["admin_level_candidates"] == [
        {"geographic_level": 1, "pack_count": 2}, {"geographic_level": 4, "pack_count": 2}]
    assert overview["candidate_count"] == 4 and overview["subnational_candidate_count"] == 3
    assert overview["related_coverage"]["status"] == "level_required"
    assert [opt["arguments"] for opt in overview["next_step"]["options"]] == [
        {**args, "geographic_level": i} for i in (1, 4)]
    assert overview["packs"] == [] and overview["joinable_candidate_count"] == 0
    narrow = call(client, "get_catalog", {**args, "geographic_level": 4})
    assert narrow["related_coverage"]["geographic_level"] == 4
    assert narrow["next_step"]["arguments"] == args
    assert narrow["subnational_candidate_count"] == 2
    empty = call(client, "get_catalog", {**args, "start": 2025})
    assert "admin_level_candidates" not in empty
    assert empty["subnational_candidate_count"] == 0
    assert "connection_family" not in empty["next_step"]["arguments"]


@pytest.mark.parametrize("count", [1, 3, 5, 8])
def test_overview_checks_related_areas_in_one_bounded_graph_read(client, monkeypatch, count):
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity",
                        lambda _: {"family": "place_or_municipality", "name": "Example City"})
    loc = "USA-CO-PLACE-20000"
    edges = [{"loc_id": f"USA-CO-{i:03}", "name": f"County {i}", "admin_level": 2,
              "relationship_kind": "overlaps", "share_of_queried_place": 1 / count,
              "direction": "outgoing", "overlap_evidence": {"target_area_share": 0.25},
              "relationship_id": f"edge{i}", "relationship_vintage": "2025@2026"}
             for i in range(count)]
    args = {"catalog": "data", "loc_id": loc, "view": "overview", "geographic_level": 2,
            "topic": "population", "start": 1995, "end": 1995}
    with patch("mapmover.runtime.loc_id_graph_info.graph_info_items",
               return_value=[{"connections": edges}]) as graph:
        out = call(client, "get_catalog", args)
        assert "related_coverage" not in call(client, "get_catalog", args, "/mcp/free/data")
        assert "related_coverage" not in call(client, "get_catalog", {**args, "view": "full"})
        graph.assert_called_once_with([loc], connection_group="overlaps", connection_family="admin_2")
    assert out["location"]["loc_id"] == loc and out["packs"] == []
    assert out["coverage_status"] == "coverage_unverified"
    assert out["coverage_evidence"] == {"direct_coverage": "not_assessed",
                                        "reason": "outside_admin_index", "observations_checked": False}
    related = out["related_coverage"]
    assert related["status"] == ("partial" if count > 6 else "matched")
    assert ("next_step" in out) == (count > 6)
    assert len(related["areas"]) == min(count, 6)
    assert [p["pack_id"] for p in related["pack_examples"]] == ["population"]
    for area in related["areas"]:
        assert area["coverage_status"] == "candidate_joins"
        assert area["share_of_related_area"] == 0.25
        assert area["example_joins"] == [{"pack_id": "population", "method": "direct", "loc_id": area["loc_id"]}]


@pytest.mark.parametrize("page,status", [
    ({"connections": []}, "no_recorded_overlap"),
    ({"connections": [], "has_more": True}, "partial"),
    ({"connections": [{"loc_id": "USA-CO-001", "relationship_kind": "within"}]}, "partial"),
    ({"error": {"code": "reference_route_unavailable"}}, "unavailable"),
])
def test_unverified_overlaps_never_create_local_examples(client, monkeypatch, page, status):
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity", lambda _: {"family": "postal_area"})
    monkeypatch.setattr("mapmover.runtime.loc_id_graph_info.graph_info_items", lambda *a, **kw: [page])
    args = {"catalog": "data", "loc_id": "USA-ZCTA-80202", "view": "overview", "geographic_level": 1}
    out = call(client, "get_catalog", args)
    assert out["related_coverage"]["status"] == status
    assert out["related_coverage"]["areas"] == [] and out["packs"] == []
    assert out["next_step"]["tool"] == ("get_loc_id_info" if status == "partial" else "get_catalog")


def test_overview_keeps_verified_join_id_separate_from_overlap_id(client, monkeypatch):
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity", lambda _: {"family": "postal_area"})
    edge = {"loc_id": "USA-CO", "name": "Colorado", "admin_level": 1,
            "relationship_kind": "overlaps", "share_of_queried_place": 1.0,
            "direction": "incoming", "overlap_evidence": {"source_area_share": 0.01}}
    monkeypatch.setattr("mapmover.runtime.loc_id_graph_info.graph_info_items",
                        lambda *a, **kw: [{"connections": [edge]}])
    args = {"catalog": "data", "loc_id": "USA-ZCTA-80202", "view": "overview", "geographic_level": 1, "delivery": "remote"}
    out = call(client, "get_catalog", args)
    area = out["related_coverage"]["areas"][0]
    assert area["loc_id"] == "USA-CO" and area["share_of_related_area"] == 0.01
    assert area["example_joins"] == [{"pack_id": "weather", "method": "verified_alias", "loc_id": "USA-G123"}]


@pytest.mark.parametrize("error,delay", [(mcp.MCPExecutionCapacityError, 2), (mcp.MCPExecutionTimeoutError, 5)])
def test_busy_overlap_lookup_preserves_place_and_retry_guidance(client, monkeypatch, error, delay):
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity", lambda _: {"family": "postal_area"})
    with patch("mapmover.runtime.loc_id_graph_info.graph_info_items", side_effect=error("busy")):
        out = call(client, "get_catalog", {"catalog": "data", "loc_id": "USA-ZCTA-80202", "view": "overview", "geographic_level": 1})
    assert out["location"]["loc_id"] == "USA-ZCTA-80202"
    assert out["related_coverage"]["status"] == "busy"
    assert out["related_coverage"]["retry_after"] == delay


@pytest.mark.parametrize("levels", [(1, 2), (1, 3, 4), (2, 5)])
def test_overview_waits_for_a_target_and_never_retries_an_empty_page(client, monkeypatch, levels):
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity", lambda _: {"family": "place_or_municipality"})
    rows = [pack(str(i), coverage_windows=[window("USA", i, 2020)]) for i in levels]
    monkeypatch.setattr(mcp, "load_api_catalog", lambda: {"packs": rows})
    args = {"catalog": "data", "loc_id": "USA-CO-PLACE-20000", "view": "overview",
            "topic": "population", "start": 2020, "end": 2020}
    with patch("mapmover.runtime.loc_id_graph_info.graph_info_items", return_value=[{"connections": []}]) as graph:
        out = call(client, "get_catalog", args)
        graph.assert_not_called()
        options = out["next_step"]["options"]
        assert [o["arguments"] for o in options] == [{**args, "geographic_level": i} for i in levels]
        assert all(o["label"] for o in options)
        miss = call(client, "get_catalog", options[0]["arguments"])
        graph.assert_called_once_with([args["loc_id"]], connection_group="overlaps",
                                      connection_family=f"admin_{levels[0]}")
        assert miss["related_coverage"]["status"] == "no_recorded_overlap"
        assert miss["next_step"]["arguments"] == args
        assert not miss["packs"]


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


def test_retired_climate_pack_is_explicit(client):
    out = call(client, "get_pack", {"pack_id": "era5_land_temperature"})
    assert out["error"]["code"] == "pack_retired"
    assert out["next_step"]["arguments"]["pack_id"] == "era5_climate_archive"
    assert "1940-2025" in out["error"]["message"] and "1979-2022" in out["error"]["message"]
    assert "rows" not in out


def test_endpoint_limits_preserve_runtime_budget():
    from mapmover.runtime.catalog_directory import endpoint_limits
    limits = {"max_rows": 500}
    free = endpoint_limits(limits, "free")
    assert free["runtime_max_rows"] == 500
    assert free["endpoint_max_rows"] == free["effective_max_rows"] == 100
    assert endpoint_limits(limits, "data")["effective_max_rows"] == 500
    assert limits == {"max_rows": 500}


@pytest.mark.parametrize("build, permitted, available", [
    ("current", True, True), ("stale", True, False), ("current", False, False),
])
def test_download_matches_selected_build_and_policy(build, permitted, available):
    from mapmover.data_loading import _apply_download_control
    row = pack(build_id="current", pack_version="1.0.0",
               material_policy={"resolution_status": "resolved", "surface_access": {"download": permitted}})
    control = {"direct_release": {"build_id": build, "version": "1.0.0",
               "files": [{"archive_path": "data.parquet"}],
               "bundles": [{"id": "full", "members": [{"archive_path": "data.parquet"}]}]}}
    _apply_download_control(row, control)
    assert row["download_available"] is available
    assert bool(row["download"].get("artifact_url")) is available


def test_archive_alias_requires_a_reviewed_identity(monkeypatch):
    import asyncio
    from types import SimpleNamespace
    from mapmover.dataset_query_service import _DatasetQueryRun
    monkeypatch.setattr("mapmover.runtime.external_reference_adapters.administrative_loc_id_aliases",
                        lambda ids: {"USA-CO": "USA-G123"})
    run = SimpleNamespace(normalized_region_ids=["USA-CO", "USA-XX"], exact_filters={"loc_id": "USA-CO"},
                          in_filters={"loc_id": ["USA-XX", "USA-CO"]})
    asyncio.run(_DatasetQueryRun.bind_climate_aliases(run))
    assert run.climate_aliases == {"USA-CO": "USA-G123"}
    assert run.exact_filters["loc_id"] == "USA-G123"
    assert run.in_filters["loc_id"] == ["USA-XX", "USA-G123"]

@pytest.mark.parametrize("loc_id,family", [
    ("USA-CO-PLACE-20000", "place_or_municipality"), ("USA-ZCTA-80202", "postal_area"),
    ("FRA-PLACE-75056", "place_or_municipality"),
])
def test_non_admin_discovery_only_suggests_available_tools(client, monkeypatch, loc_id, family):
    monkeypatch.setattr("mapmover.runtime.loc_id_graph_info.graph_info_items",
                        lambda *a, **kw: [{"connections": []}])
    monkeypatch.setattr("mapmover.runtime.reference_graph.identity",
                        lambda _: {"family": family, "name": "Example", "admin_level": None})
    for path in ("/mcp/free", "/mcp/free/data"):
        result = call(client, "get_catalog", {"catalog": "data", "loc_id": loc_id,
                                             "geographic_level": 2}, path)
        assert result["location"]["name"] == "Example"
        assert result["location"]["family"] == family
        assert "no administrative level" in result["coverage_note"]
        assert result["join_summary"].get("unverified", 0) == result["pack_count"]
        overview = call(client, "get_catalog", {"catalog": "data", "loc_id": loc_id,
                                                "view": "overview", "geographic_level": 2}, path)
        assert overview["packs"] == [] and overview["candidate_count"] == result["pack_count"]
        if path == "/mcp/free":
            assert overview["related_coverage"]["status"] == "no_recorded_overlap"
            assert overview["next_step"] == {
                "action": "list_geographic_levels", "tool": "get_catalog",
                "arguments": {"catalog": "data", "loc_id": loc_id, "view": "overview"}}
            assert result["next_step"]["tool"] == "get_loc_id_info"
            assert result["next_step"]["arguments"] == {
                "loc_id": loc_id, "connection_group": "overlaps", "connection_family": "admin_2"}
        else:
            assert "next_step" not in result and "next_step" not in overview
