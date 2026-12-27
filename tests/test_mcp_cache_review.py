from mapmover.runtime import reference_prewarm as warm
from mapmover.routes.mcp import _tool_usage_scope


def test_identity_override_is_opt_in_published_and_bounded(monkeypatch):
    key = "DAEDAL_PREWARM_IDENTITY_COUNTRIES"
    catalog = {"country_profiles": [{"country_code": c, "release_status": "published"}
                                    for c in ("USA", "CAN", "BRA", "ITA")]}
    monkeypatch.delenv(key, raising=False)
    assert warm._identity_targets(catalog) == ["USA"]
    monkeypatch.setenv(key, "can, XYZ, USA, CAN, BRA, ITA")
    assert warm._identity_targets(catalog) == ["CAN", "USA", "BRA"]
    monkeypatch.setenv(key, "")
    assert warm._identity_targets(catalog) == []


def test_scope_telemetry_omits_location_and_invalid_hints():
    args = {"iso3": "can", "value": "private", "country_hint": "CAN-ON"}
    assert _tool_usage_scope("convert_reference", args) == {"mcp_reference_country": "CAN"}
    assert _tool_usage_scope("convert_reference", {"country_hint": "CAN-ON"}) == {}
    assert _tool_usage_scope("resolve_point", args) == {}
    assert _tool_usage_scope("get_data", {"offset": 0}) == {"mcp_page_stage": "first"}
    assert _tool_usage_scope("get_data", {"offset": 800}) == {"mcp_page_stage": "continuation"}
    assert _tool_usage_scope("get_data", []) == {}
