from jsonschema import Draft202012Validator

from contracts.mcp_catalog_directory import directory
from contracts.mcp_discovery import (
    mcp_full_pack_detail,
    mcp_pack_metric_detail,
    mcp_pack_metric_search,
    mcp_pack_source_detail,
    pack_roster_view,
    selectable_field_counts,
)
from contracts.mcp_surface import build_tool_definitions
from contracts.mcp_tool_help import tool_help_payload


def test_pack_views_share_only_identical_country_rosters():
    codes = [f"C{i:02}" for i in range(216)]
    pack = profile_pack()
    pack["location"] = {"scopes": codes, "coverage_contract": {"countries": codes, "start": 1998},
                        "geographic_coverage": {"countries": codes, "end": 2025}}
    for result in (mcp_full_pack_detail(pack, catalog="data"),
                   mcp_pack_source_detail(pack, source_id="world_factbook_static"),
                   mcp_pack_metric_search(pack, query="latitude"),
                   mcp_pack_metric_detail(pack, metric_ids=["latitude"])):
        location = result["location"]
        assert location["scopes"] == codes
        assert location["coverage_contract"] == {"countries_ref": "location.scopes", "start": 1998}
        assert location["geographic_coverage"] == {"countries_ref": "location.scopes", "end": 2025}
    assert pack["location"]["coverage_contract"]["countries"] == codes
    pack["location"]["geographic_coverage"]["countries"] = codes[1:]
    assert mcp_full_pack_detail(pack, catalog="data")["location"]["geographic_coverage"]["countries"] == codes[1:]


def profile_pack():
    return {"pack_id": "world_factbook", "sources": [
        {"source_id": "world_factbook_static", "metrics": {
            "capital_name": {"value_type": "string", "role": "short_text"},
            "latitude": {"value_type": "number", "role": "measure"}}},
        {"source_id": "world_factbook_profiles", "metrics": {
            "value": {"value_type": "string", "role": "narrative", "aggregation": "none"}},
         "filterable_fields": ["field", "factbook_edition", "source_factbook_code"],
         "dimensions": {"note": {"return_in_rows": True}},
         "row_key": ["factbook_edition", "source_factbook_code", "ordinal"],
         "profile_fields": [{"field": "Currency code", "editions": [2001, 2002]},
                            {"field": "Currency", "editions": [2000, 2001]},
                            {"field": "Land use", "editions": [2000, 2026]}]},
    ]}


def test_heading_search_uses_editions_without_changing_metric_count():
    pack = profile_pack()
    result = mcp_pack_metric_search(pack, query="Currency")
    assert result["profile_match_count"] == 2 and result["match_count"] == 0
    assert result["profile_matches"][0]["field"] == "Currency"
    assert "retry_hint" not in result
    one = mcp_pack_metric_search(pack, query="2002 CURRENCY")
    assert one["profile_matches"] == [{"source_id": "world_factbook_profiles",
                                       "metric_id": "value", "field": "Currency code",
                                       "editions": [2001, 2002]}]
    assert "profile_matches" not in mcp_pack_metric_search(pack, query="currency 2003")
    assert "retry_hint" in mcp_pack_metric_search(pack, query="Ottawa")


def test_catalog_and_pack_separate_types_without_inventing_legacy_counts():
    pack = profile_pack()
    counts = {"numeric": 1, "text": 2, "date": 0, "other": 0}
    assert selectable_field_counts({"old": {"name": "Unspecified"}}) == {}
    result = directory([pack], {}, lambda row: {})
    assert result["packs"][0]["field_counts"] == counts
    roster = pack_roster_view(mcp_full_pack_detail(pack, catalog="data"), "summary")
    assert roster["field_counts"] == counts
    assert roster["sources"][1]["profile_field_count"] == 3
    assert roster["sources"][0]["field_counts"]["numeric"] == 1
    assert "profile_fields" not in roster["sources"][1]


def test_source_exposes_context_and_metric_operations():
    pack = profile_pack()
    detail = mcp_pack_source_detail(pack, source_id="world_factbook_profiles")
    assert detail["query_contract"]["row_context"] == ["note"]
    assert detail["query_contract"]["row_key"][-1] == "ordinal"
    assert detail["profile_fields"] == pack["sources"][1]["profile_fields"]
    assert detail["metrics"][0]["supported_operations"] == ["select", "sort"]
    assert detail["next_step"]["arguments"]["metrics"] == ["value"]
    metric = mcp_pack_metric_detail(pack, metric_ids=["latitude"])["metrics"][0]
    assert "compare" in metric["occurrences"][0]["supported_operations"]


def test_text_help_examples_validate_against_shared_tool_schema():
    for tool in build_tool_definitions():
        if tool["name"] in {"get_pack", "get_data"}:
            help_result = tool_help_payload(tool["name"], tool_definition=tool, available_on_facades=[])
            assert any(row["pack_id"] == "world_factbook" for row in help_result["examples"])
            validator = Draft202012Validator(tool["inputSchema"])
            for example in help_result["examples"]:
                validator.validate(example)


def test_metric_search_retargets_wdi_without_changing_default():
    template = {"source_id": "wb_economy", "metrics": ["gdp_current_usd"], "limit": 25,
                "filters": {"region_ids": ["CAN"], "time": {"value": 2024}},
                "sort": {"field": "gdp_current_usd", "direction": "desc"}}
    pack = {"pack_id": "world_bank_wdi", "quick_start": {"first_query_template": template},
            "sources": [{"source_id": "wb_economy", "catalog_surfaces": ["mcp"], "metrics": {"gdp_current_usd": {}}},
                        {"source_id": "wb_infrastructure", "catalog_surfaces": ["mcp"], "metrics": {
                            "internet_users_pct": {"name": "Internet users", "years": [1990, 2025]},
                            "historical": {"name": "Historical", "years": [1990, 2010]}}}]}
    pack.update(location={"countries": ["example"] * 500},
                material_policy={"citation": {"text": "Test citation"}}, license="Test license")
    result = mcp_pack_metric_search(pack, query="internet")
    assert "location" not in result and "quick_start" not in result
    assert result["citation"] == "Test citation" and result["license"] == "Test license"
    assert result["next_step"] == {"tool": "get_data", "arguments": {
        "pack_id": "world_bank_wdi", "source_id": "wb_infrastructure", "metrics": ["internet_users_pct"],
        "filters": template["filters"], "limit": 25}}
    assert mcp_pack_metric_search(pack, query="historical")["next_step"]["tool"] == "get_pack"
    assert "next_step" not in mcp_pack_metric_search(pack, query="missing")
    assert template["metrics"] == ["gdp_current_usd"]
    assert template["sort"]["field"] == "gdp_current_usd"
    for pack_id in ("un_sdg", "un_wpp"):
        result = mcp_pack_metric_search(dict(pack, pack_id=pack_id), query="internet")
        assert "location" not in result and "quick_start" not in result
        assert result["metrics"] and result["license"] == "Test license" and result["next_step"]


def test_metric_search_explains_secondary_matches_and_drops_stale_sort():
    pack = {"pack_id": "usa_lodes", "quick_start": {"first_query_template": {
        "source_id": "lodes", "metrics": ["CNS05"], "sort": {"field": "CNS05", "direction": "desc"}}},
        "sources": [{"source_id": "lodes", "catalog_surfaces": ["mcp"], "metrics": {
            "CNS06": {"name": "Wholesale Trade Jobs", "description": "Useful with manufacturing."},
            "CNS04": {"name": "Employment", "keywords": ["manufacturing"]},
            "CNS05": {"name": "Manufacturing Jobs"}}}]}
    result = mcp_pack_metric_search(pack, query="manufacturing")
    assert [(m["metric_id"], m["matched_fields"]) for m in result["metrics"]] == [
        ("CNS05", ["name"]), ("CNS04", ["keywords"]), ("CNS06", ["description"])]
    assert result["next_step"]["arguments"]["sort"]["field"] == "CNS05"
    args = mcp_pack_metric_search(pack, query="wholesale")["next_step"]["arguments"]
    assert args["metrics"] == ["CNS06"] and "sort" not in args


def test_hosted_concurrency_guidance():
    from mapmover.mcp_facade_catalog import get_server_description
    for scope in ("free/research", "research"):
        instructions = get_server_description(scope)
        assert "one hosted request at a time" in instructions
        assert "Retry only the rejected call once" in instructions
    from contracts.mcp_tool_help import topic_help_payload
    for topic in ("overview", "geometry", "data"):
        assert "retry_after" in topic_help_payload(topic)["concurrency"]
    tool = next(t for t in build_tool_definitions() if t["name"] == "get_data")
    args = dict(tool_definition=tool, available_on_facades=["free"])
    assert "Retry-After" in tool_help_payload("get_data", **args)["concurrency"]
    assert "concurrency" not in tool_help_payload("get_data", local_installed=True, **args)


def test_get_shape_edition_accepts_temporal_and_snapshot_metadata():
    tool = next(t for t in build_tool_definitions() if t["name"] == "get_shape")
    validator = Draft202012Validator(tool["outputSchema"])
    item = {"loc_id": "USA-CA-075", "source_year": 2026}
    result = {"ok": True, "selection": "exact_loc_ids", "items": [item]}
    validator.validate(result)
    for edition in ({"admin_level": 2, "source_year": 2026, "source_release_id": "annual"},
                    {"selection_basis": "selected_snapshot", "source_vintage": "2026"},
                    "2026", None):
        item["source_edition"] = edition
        validator.validate(result)
    for invalid in (True, 2026, []):
        item["source_edition"] = invalid
        assert not validator.is_valid(result)
