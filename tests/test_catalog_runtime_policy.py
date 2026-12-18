from unittest.mock import patch
from mapmover.api_query_commercial import pack_effective_access
from mapmover import mcp_facade_catalog as facade


def pack(pid, query_profile, pricing="free"):
    return {"pack_id": pid, "pack_version": "1", "product_policy": {"pricing": pricing, "query_profile": query_profile}}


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
