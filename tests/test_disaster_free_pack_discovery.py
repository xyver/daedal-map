from contracts.mcp_discovery import mcp_full_pack_detail
from contracts.catalog_products import is_paid, tool_names


def test_event_product_uses_catalog_pricing_independently_of_query_profile():
    pack = {"pack_id": "new_event_source", "product_policy": {"pricing": "free", "query_profile": "event_data"}}
    assert not is_paid(pack)
    assert "get_event" in tool_names(pack)
    pack["product_policy"]["pricing"] = "paid"
    assert is_paid(pack)
    assert "get_event" in tool_names(pack)


def test_get_pack_surfaces_build_identity_and_source_citation():
    pack = {
        "pack_id": "hurricanes", "pack_version": "1.2.0", "build_id": "example-build",
        "build_changes": ["Updated event data"], "paid_data_calls": False,
        "material_policy": {
            "citation": {"text": "NOAA IBTrACS source citation"},
            "attribution": {"text": "NOAA IBTrACS attribution"},
        },
    }
    detail = mcp_full_pack_detail(pack, catalog="data")
    assert detail["build_id"] == "example-build"
    assert detail["build_changes"] == ["Updated event data"]
    assert detail["citation"] == "NOAA IBTrACS source citation"
    assert detail["attribution_text"] == "NOAA IBTrACS attribution"
    assert "pricing" not in detail
