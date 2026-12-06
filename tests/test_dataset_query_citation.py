"""Dataset query citations survive the shared HTTP/MCP service port."""
from types import SimpleNamespace

import pytest

from mapmover import dataset_query_service as service
from mapmover.routes.mcp import _tool_result


@pytest.mark.parametrize(("source_id", "pack_id"), [
    ("cbp", "usa_cbp"),
    ("susb", "usa_susb"),
    ("cejst_classification", "cejst"),
    ("cejst_burdens", "cejst"),
    ("usa_opportunity_zones", "usa_opportunity_zones"),
    ("lodes", "usa_lodes"),
])
def test_catalog_citation_reaches_query_and_mcp_provenance(monkeypatch, source_id, pack_id):
    source = {
        "source_id": source_id, "pack_id": pack_id,
        "attribution_lines": ["Source: U.S. Census Bureau."],
        "citation": {"entries": [{
            "role": "primary",
            "parts": {"agency": "U.S. Census Bureau", "title": source_id,
                      "url": "https://www.census.gov/", "license": "Public Domain"},
        }]},
    }
    pack = {"pack_id": pack_id, "pack_name": pack_id, "pack_version": "1.1.0"}
    monkeypatch.setattr(service, "_source_material_record", lambda sid: source if sid == source_id else {})
    monkeypatch.setattr(service, "_pack_material_record", lambda pid: pack if pid == pack_id else {})
    monkeypatch.setattr(service, "load_source_metadata", lambda sid: {"metrics": {"est": {"unit": "count"}}})
    monkeypatch.setattr(service, "collect_metric_response_contract",
                        lambda *args, **kwargs: {
                            "warnings": [], "metric_availability": {},
                            "response_obligations": {},
                        })
    run = SimpleNamespace(
        spec=SimpleNamespace(source_id=source_id, metadata_source_id=source_id,
                             pack_id=pack_id, query_mode="single_source"),
        normalized_region_ids=[], normalized_time=None, equals_filters={},
        raw_compare_filters={}, unrecognized_region_ids=[], truncated=False,
        selected_dimensions=[], limit=10, next_offset=None, metrics=["est"],
        request_id="test", normalized_sort=None, dimension_ids=[],
        label_columns=False, offset=0, sort_defaulted=False,
        include_provenance=False,
    )
    payload, warnings = service._DatasetQueryRun.build_response_payload(
        run, [{"loc_id": "USA-CA-001", "est": 1}], 0
    )
    assert warnings == []
    assert payload["citation"]["sources"][0]["agency"] == "U.S. Census Bureau"
    assert payload["citation"]["daedalmap"]["version"] == "1.1.0"
    wrapped = _tool_result(payload)["structuredContent"]
    assert wrapped["provenance"]["status"] == "reported"
    assert "Public Domain" in wrapped["provenance"]["licenses"]

