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


def test_eez_citation_and_us_flood_alternate_source(monkeypatch):
    monkeypatch.setattr(service, "_source_material_record", lambda sid: {})
    monkeypatch.setattr(service, "_pack_material_record", lambda pid: {})
    monkeypatch.setattr(service, "load_source_metadata", lambda sid: {
        "eez_geography_derivation": {"license": "CC BY 4.0", "source_url": "https://doi.org/10.14284/632"},
        "row_annotations": {"eez_attribution": "VLIZ"},
    } if sid == "earthquakes_events" else {})
    monkeypatch.setattr(service, "collect_metric_response_contract", lambda *args, **kwargs: {
        "warnings": [], "metric_availability": {}, "response_obligations": {},
    })
    run = SimpleNamespace(
        spec=SimpleNamespace(source_id="earthquakes_events", metadata_source_id=None,
                             pack_id="earthquakes", query_mode="single_source_events"),
        normalized_region_ids=["JPN"], normalized_time=None, equals_filters={}, raw_compare_filters={},
        unrecognized_region_ids=[], truncated=False, selected_dimensions=[], limit=10, next_offset=None,
        metrics=["event_count"], request_id="test", normalized_sort=None, dimension_ids=[],
        label_columns=False, offset=0, sort_defaulted=False, include_provenance=True, resolved_from_pack=True,
    )
    payload, _ = service._DatasetQueryRun.build_response_payload(run, [{"matched_via": "eez"}], 0)
    assert payload["provenance"]["licenses"] == ["CC BY 4.0"]
    assert "CC BY 4.0" in _tool_result(payload)["structuredContent"]["provenance"]["licenses"]
    payload, _ = service._DatasetQueryRun.build_response_payload(run, [{"matched_via": "origin"}], 0)
    assert "CC BY 4.0" not in payload["provenance"]["licenses"]
    run.spec.source_id = run.spec.pack_id = "floods"
    run.normalized_region_ids = ["USA-TX"]
    _, warnings = service._DatasetQueryRun.build_response_payload(run, [], 0)
    assert any(w.get("source_id") == "noaa_storm_events_floods" for w in warnings)
    run.resolved_from_pack = False
    _, warnings = service._DatasetQueryRun.build_response_payload(run, [], 0)
    assert not any(w["code"] == "alternate_flood_source" for w in warnings)

