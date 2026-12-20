import pytest
from unittest.mock import patch
from mapmover.api_query_commercial import pack_effective_access
from mapmover import mcp_facade_catalog as facade


def pack(pid, query_profile, pricing="free"):
    return {"pack_id": pid, "pack_version": "1",
            "material_policy": {"permission": "paid", "hosted_access": {"publication_ready": True}},
            "product_policy": {"pricing": pricing, "query_profile": query_profile}}


def test_pack_tools_follow_catalog_refresh():
    original = facade._facade_tools_cached
    original.cache_clear()
    try:
        with patch.object(facade, "load_api_catalog", return_value={"packs": [pack("dynamic_pack", "standard_data")]}), \
             patch.object(facade, "control_catalog_cache_epoch", return_value=101):
            assert "get_event" not in facade._facade_tool_names("dynamic_pack")
            assert "get_event" not in {tool["name"] for tool in facade._facade_tools("dynamic_pack")}
        with patch.object(facade, "load_api_catalog", return_value={"packs": [pack("dynamic_pack", "event_data")]}), \
             patch.object(facade, "control_catalog_cache_epoch", return_value=102):
            assert "get_event" in facade._facade_tool_names("dynamic_pack")
            assert "get_event" in {tool["name"] for tool in facade._facade_tools("dynamic_pack")}
    finally:
        facade._facade_tools_cached.cache_clear()


def test_product_pack_ids_and_pricing_are_catalog_backed():
    with patch.object(facade, "load_api_catalog", return_value={"packs": [
        pack("catalog_free", "standard_data"), pack("catalog_paid", "standard_data", "paid")]}):
        assert facade._free_pack_ids() == {"catalog_free"}
        assert facade._paid_pack_ids() == {"catalog_paid"}
        assert facade._normalize_pack_id("catalog_free") == "catalog_free"
        assert facade._normalize_pack_id("retired_pack") is None


def test_invalid_product_policy_denies_even_when_material_is_published():
    row = {"pack_id": "broken", "product_policy": {"pricing": "free", "query_profile": "unknown"},
           "material_policy": {"permission": "paid", "hosted_access": {"publication_ready": True}}}
    with patch("mapmover.data_loading.load_catalog", return_value={"packs": [row]}):
        access = pack_effective_access("broken")
    assert not access["allow"]
    assert not access["publication_cleared"]


def test_unavailable_rows_cannot_expose_tools_or_prompts():
    valid = pack("visible", "event_data")
    rows = [valid, dict(valid, pack_id="hidden", catalog_surfaces=[]),
            dict(valid, pack_id="unknown", product_policy_unverified=True),
            pack("invalid", "unknown"), dict(valid, pack_id="draft", release_state="draft")]
    with patch.object(facade, "load_api_catalog", return_value={"packs": rows}):
        assert facade._api_catalog_packs() == [valid]
        assert facade._normalize_pack_id("hidden") is None


def test_stale_detail_loses_event_prompts_and_paid_price_card():
    from mapmover.data_loading import _refresh_product_fields
    detail = {"prompt_names": ["old"], "pricing": {"model": "obsolete"},
              "capabilities": ["get_event"], "server_profile": {"pricing": "paid"}}
    _refresh_product_fields(detail, pack("changed", "standard_data"))
    assert detail["prompt_names"] == []
    assert "get_event" not in detail["capabilities"]
    assert detail["server_profile"]["pricing"] == "free"
    assert "pricing" not in detail

@pytest.mark.parametrize("pricing,permission,ready,mode,billing,lane", [
    ("free", "paid", True, "enforce", "inherit", "free"),
    ("paid", "paid", True, "enforce", "inherit", "metered"),
    ("paid", "free", True, "enforce", "metered", "free"),
    ("paid", "paid", True, "launch_free", "inherit", "free"),
    ("free", "paid", True, "enforce", "metered", "metered"),
    ("paid", "paid", True, "enforce", "free", "free"),
    ("free", "paid", False, "launch_free", "inherit", "blocked"),
    ("free", "paid", True, "enforce", "disabled", "blocked"),
])
def test_access_rosters_and_reuse_have_one_catalog_owner(pricing, permission, ready, mode, billing, lane):
    from contracts.access_policy import DEFAULT_POLICY
    from contracts.mcp_discovery import mcp_full_pack_detail
    from contracts.mcp_catalog_directory import directory
    from mapmover.routes import mcp

    row = pack("sample", "event_data", pricing)
    row["material_policy"] = {
        "permission": permission, "hosted_access": {"publication_ready": ready},
        "licenses": ["Reviewed terms"], "commercial_use": "requires_permission",
        "redistribution": {"status": "restricted"}, "reuse_obligations": [{"source_offer_required": True}],
    }
    catalog = {"packs": [row]}
    policy = {**DEFAULT_POLICY, "mode": mode, "packs": {"sample": {"billing": billing}}}
    with patch("contracts.access_policy.load_access_policy", return_value=policy), \
            patch.object(facade, "load_api_catalog", return_value=catalog), \
            patch.object(mcp, "load_api_catalog", return_value=catalog):
        assert ("sample" in facade._free_pack_ids()) == (lane == "free")
        assert ("sample" in facade._paid_pack_ids()) == (lane == "metered")
        for route in ("free", "free/data"):
            assert bool(mcp._filter_catalog_payload_for_facade(catalog, route)["packs"]) == (lane == "free")
            assert bool(mcp._prompt_packs(route)[0]) == (lane == "free")
        item = directory([row], {}, facade.hosted_pack_access)["packs"][0]
        assert item["hosted_access"]["get_data"] == lane
        detail = mcp_full_pack_detail(row, catalog="data")
        for result in (item, detail):
            assert result["commercial_use"] == "requires_permission"
            assert result["redistribution_status"] == "restricted"
            assert result["reuse_obligations"] == row["material_policy"]["reuse_obligations"]
            assert result["licenses"] == ["Reviewed terms"]


def test_stale_generated_legal_fields_cannot_clear_a_missing_policy():
    from mapmover.data_loading import _merge_published_facts

    old = dict(pack("sample", "event_data"), license="Old terms", commercial_use="allowed", description="prose")
    live = {"pack_id": "sample", "pack_version": "2", "product_policy": old["product_policy"]}
    merged = _merge_published_facts(old, live)
    assert merged == dict(live, description="prose")
    assert facade.hosted_pack_access(merged)["get_data"] == "blocked"
    assert "material_policy" in old

def test_source_terms_are_independent_of_pack_pricing_and_sibling_sources():
    from contracts.material_policy import query_result_citation

    source = {"material_policy": {"licenses": ["Source terms"], "redistribution": {"status": "allowed"},
                                   "reuse_obligations": [{"source_offer_required": True}]}}
    parent = {"pack_id": "sample", "material_policy": {"licenses": ["Source terms", "Sibling"],
                                                       "commercial_use": "requires_permission"}}
    result = query_result_citation(source, parent)
    assert result["licenses"] == ["Source terms"]
    assert result["redistribution_status"] == "allowed"
    assert result["reuse_obligations"] == source["material_policy"]["reuse_obligations"]
    assert "commercial_use" not in result
