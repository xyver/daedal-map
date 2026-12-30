"""First-call guidance must follow the active roster, scope and selected data."""
import asyncio
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from contracts.mcp_catalog_directory import directory
from contracts.mcp_discovery import metric_suggestions, mcp_pack_metric_detail, mcp_full_pack_detail
from contracts.mcp_tool_help import topic_help_payload
from mapmover.api_query_scope import parse_time_filter
from mapmover.mcp_facade_catalog import _facade_tools
from mapmover.routes import mcp
from mapmover.runtime import external_reference_adapters as adapters
from mapmover.runtime import geography_source_credits as credits
from mapmover.runtime.disaster_presentation import annotate_disaster_rows


@pytest.mark.parametrize("scope", ["free", "free/geometry", "free/geography", "free/data", "bridges", "geography", "data"])
def test_overview_lists_every_callable_tool(scope):
    names = [tool["name"] for tool in _facade_tools(scope)]
    help_data = topic_help_payload("overview", available_tool_names=names, facade_id=scope)
    assert help_data["available_tools"] == sorted(names)
    assert help_data["tool_count"] == len(names)
    assert all(w["next_call"]["tool"] in names for w in help_data["workflows"])


@pytest.mark.parametrize("scope,levels,alias", [
    ("USA", [0, 1, 2, 3], "USA-NY-061"), ("FRA", [0, 1, 2], "FRA-11-75"),
    ("CAN", [0, 1, 2], None), ("ZZZ", [], None),
])
def test_handoff_keeps_identity_and_only_offers_available_routes(scope, levels, alias):
    loc = scope + "-G11234-G25678"
    row = {"loc_id": loc, "admin_level": 2}
    raw = {"country": scope, "matched": row, "stack": [row], "point": {"lat": 0, "lon": 0},
           "query_layout": "global_admin0_2_point"}
    catalog = {"country_profiles": [{"country_code": scope, "release_status": "published",
                                     "admin_levels": [{"level": level} for level in levels]}] if levels else []}
    with patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value=catalog):
        result = mcp._shape_resolve_point_payload(raw, "test")
    with patch.object(adapters, "administrative_loc_id_aliases", return_value={loc: alias} if alias else {}):
        asyncio.run(mcp._add_point_country_ids([result, {"error": {}}]))
    assert result["deepest_resolved_loc_id"] == loc == result["stack"][0]["loc_id"]
    assert result["join_guidance"].get("country_loc_id") == alias
    assert ("next_call" in result["join_guidance"]) == bool(levels)
    if levels:
        assert result["join_guidance"]["next_call"]["arguments"] == {
            "scope_id": scope, "family": "administrative", "lat": 0, "lon": 0}
    assert ("deeper_country_scope" in result) == (len(levels) > 3)
    assert "country_loc_id" not in row


def test_alias_fallback_never_reverses_a_readable_id():
    ids = ["USA-NY-061", "USA-G1123-G2456", "MARINE-123", None]
    with patch.object(adapters, "administrative_loc_id_aliases",
                      side_effect=adapters.ExternalReferenceUnavailable("offline")) as lookup:
        assert adapters.display_country_ids(ids) == {}
        lookup.assert_called_once_with([ids[1]])
    with patch.object(adapters, "administrative_loc_id_aliases", return_value={ids[1]: ids[0]}), patch(
        "mapmover.runtime.reference_graph.identities", return_value=[{"loc_id": ids[1], "name": "New York"}]
    ):
        rows = [{"affected_loc_id": ids[1]}]
        annotate_disaster_rows(rows, affected=True)
        assert rows == [{"affected_loc_id": ids[1], "affected_country_loc_id": ids[0], "affected_name": "New York"}]


@pytest.mark.parametrize("citations", [[], [{"source_system": "Local", "license": "Public Domain"}]])
@pytest.mark.parametrize("facade", [None, "research", "free/research", "free/geometry"])
def test_point_credits_keep_release_fallback(citations, facade):
    summary = {"scope_id": "GLOBAL", "licenses": ["Other"] * 25, "release_id": "release"}
    with patch.object(credits, "geography_source_citations", return_value=citations), patch.object(
        credits, "geography_source_license_summaries", return_value=[summary]
    ):
        result = mcp._geography_tool_result({"point": {"lat": 1, "lon": 2}}, facade=facade)["structuredContent"]
    record = result["source_license_summaries"][0]
    if citations:
        assert result["source_citations"] == citations
        assert "licenses" not in record
        if facade in {"research", "free/research"}:
            assert record["full_terms"]["mcp_endpoint"] == "/mcp/free/geometry"
        else:
            assert "mcp_endpoint" not in record["full_terms"]
        assert record["full_terms"]["arguments"] == {"scope_id": "GLOBAL", "detail": "full"}
    else:
        assert record == summary
    assert len(result["_agent_safety"]["notice"]) < 80


@pytest.mark.parametrize("labels,existing,expected", [
    (["Public Domain"], "", "Public Domain"),
    (["A", "B", "A"], None, "A / B"),
    (["Restricted", "Public Domain"], "Restricted", "Restricted"),
    ([], "", ""),
])
def test_license_display_preserves_restrictions(labels, existing, expected):
    pack = {"pack_id": "sample", "paid_data_calls": False, "license": existing,
            "material_policy": {"licenses": labels, "commercial_use": "requires_permission"}}
    for item in (mcp_full_pack_detail(pack, catalog="data"),
                 directory([pack], {"catalog": "data"}, lambda row: {})["packs"][0]):
        assert (item.get("license") or "") == expected
        assert item["commercial_use"] == "requires_permission"
        assert item.get("licenses", []) == list(dict.fromkeys(labels))


def test_suggestions_are_scoped_bounded_and_do_not_execute_a_guess():
    pack = {"pack_id": "sample", "sources": [
        {"source_id": "temperature", "metrics": {f"t{i}": {"name": f"Mean temperature {i}"} for i in range(5)}},
        {"source_id": "other", "metrics": {"temp": {"name": "Mean temperature"}}}]}
    assert len(metric_suggestions(pack, "mean_temperature")) == 3
    assert metric_suggestions(pack, "temperature", source_id="other") == [
        {"metric_id": "temp", "name": "Mean temperature", "source_id": "other"}]
    assert not metric_suggestions(pack, "unrelated")
    error = mcp_pack_metric_detail(pack, metric_ids=["mean_temperature"])["error"]
    assert len(error["details"]["suggestions"]) == 3
    result = {"pack_id": "sample", "error": {"code": "metric_not_available",
                                             "details": {"unknown_metric": "mean_temperature"}}}
    with patch.object(mcp, "load_api_pack_detail", return_value=pack):
        asyncio.run(mcp._add_metric_guidance(result, {"source_id": "other"}))
    assert result["next_step"]["tool"] == "get_pack"
    assert result["next_step"]["arguments"]["metrics"] == ["temp"]


@pytest.mark.parametrize("raw,expected", [(2020, 2020), ("1993", 1993), ("2008-02-29", 2008)])
def test_annual_dates_and_years_use_the_same_filter(raw, expected):
    spec = SimpleNamespace(time_field="year", time_granularity="annual")
    assert parse_time_filter(spec, {"value": raw})[1] == {"year": expected}
    assert parse_time_filter(spec, {"start": raw, "end": raw})[0] == {"start": expected, "end": expected}
    with pytest.raises(ValueError, match="invalid_time_value"):
        parse_time_filter(spec, {"start": "unknown"})
    with pytest.raises(ValueError, match="start_after_end"):
        parse_time_filter(spec, {"start": "2022-01-01", "end": "2021-12-31"})


@pytest.mark.parametrize("query,expected", [
    ("total_rainfall", ["rainfall_jan", "rainfall_jul"]),
    ("mean_temperature", ["temp"]),
    ("unrelated", []),
])
def test_pack_error_guidance_matches_published_suggestions(query, expected):
    pack = {"pack_id": "sample", "sources": [{"source_id": "observations", "metrics": {
        "rainfall_jan": {"name": "Total rainfall January"},
        "rainfall_jul": {"name": "Total rainfall July"},
        "temp": {"name": "Mean temperature"},
    }}]}
    raw = mcp_pack_metric_detail(pack, metric_ids=[query])
    normalized = mcp.normalize_data_tool_error("get_pack", raw)
    payload = mcp._tool_result(normalized, is_error=True)["structuredContent"]
    assert payload["next_step"]["tool"] == "get_pack"
    assert payload["next_step"]["arguments"].get("metrics", []) == expected
    assert payload["guidance"]["message"] == payload["error"]["retry_hint"]
    for metric in expected:
        assert metric in payload["guidance"]["message"]


def test_hosted_setup_separates_primary_and_saved_connections():
    from contracts import agent_surface as surface

    primary = ["/mcp/free/research", "/mcp/free/geometry", "/mcp/research", "/mcp/geometry", "/mcp/account"]
    saved = {"/mcp/free/geography", "/mcp/free", "/mcp", "/mcp/free/data", "/mcp/geography",
             "/mcp/data", "/mcp/bridges", "/mcp/reverse-geocoding", "/mcp/boundaries"}
    paths = [row[0] for row in surface.HOSTED_MCP_CONNECTIONS]
    assert len(paths) == len(set(paths))
    assert set(paths) == set(primary) | saved
    for render in (surface.render_app_llms_txt, surface.render_site_llms_txt, surface.render_site_llms_full):
        text = render(app_origin="https://example.org")
        assert "Smithery remains pointed" not in text
        setup = text.split("## Hosted MCP connections", 1)[1]
        choices, existing = setup.split("### Existing connections and specialist tools", 1)
        assert all(f"`https://example.org{path}`" in choices for path in primary)
        for path in saved:
            link = f"`https://example.org{path}`"
            assert link not in choices and link in existing
