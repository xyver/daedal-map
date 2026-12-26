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


def test_coverage_discovery_example_only_uses_declared_filters():
    from contracts.mcp_discovery import mcp_pack_source_detail
    source = dict(source_id="hazard_coverage", catalog_surfaces=["mcp"],
                  metrics={"coverage_events": {"name": "Events"}},
                  filterable_fields=["scope", "window_years"], sortable_fields=[],
                  example_equals={"scope": "GLOBAL", "window_years": 10},
                  dimensions={"window_years": {"values": [1, 10, 20]}})
    pack = dict(pack_id="hazard", sources=[source])
    def detail():
        return mcp_pack_source_detail(pack, source_id=source["source_id"], source_metadata=lambda _: source)
    result = detail()
    assert result["next_step"]["arguments"]["filters"]["equals"] == source["example_equals"]
    assert result["next_step"]["arguments"]["limit"] == 1
    assert result["query_contract"]["dimension_values"]["window_years"] == [1, 10, 20]
    assert "time" not in result["next_step"]["arguments"]["filters"]
    source["time_field"] = "year"
    source["filterable_fields"].append("year")
    source["example_equals"]["year"] = 2025
    assert detail()["next_step"]["arguments"]["filters"] == {
        "equals": source["example_equals"], "time": {"value": 2025}
    }
    source["example_equals"]["undeclared"] = "unknown"
    assert detail()["next_step"]["arguments"]["filters"] == {}
