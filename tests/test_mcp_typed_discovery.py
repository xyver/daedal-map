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
