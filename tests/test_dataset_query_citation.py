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
                             pack_id=pack_id, query_mode="single_source", time_field=None),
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
    monkeypatch.setattr(service, "_source_material_record", lambda sid: {
        "material_policy": {
            "attribution": {"lines": ["Source: USGS."]},
            "citation": {"entries": [{"role": "primary", "parts": {"agency": "USGS", "title": "Earthquakes"}}]},
        }
    } if sid == "earthquakes_events" else {})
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
                             pack_id="earthquakes", query_mode="single_source_events", time_field="timestamp"),
        event_label_columns=[], requested_sort_count=0, normalized_region_ids=["JPN"], normalized_time=None, equals_filters={}, raw_compare_filters={},
        unrecognized_region_ids=[], truncated=False, selected_dimensions=[], limit=10, next_offset=None,
        metrics=["event_count"], request_id="test", normalized_sort=None, dimension_ids=[],
        label_columns=False, offset=0, sort_defaulted=False, include_provenance=True, resolved_from_pack=True,
    )
    payload, _ = service._DatasetQueryRun.build_response_payload(run, [{"matched_via": "eez"}], 0)
    assert payload["provenance"]["licenses"] == ["CC BY 4.0"]
    assert [entry["agency"] for entry in payload["citation"]["sources"]] == ["USGS", "Flanders Marine Institute"]
    assert "Source: USGS." in payload["citation"]["attribution"]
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
    from mapmover import api_query_runtime

    monkeypatch.setattr(api_query_runtime, "_preferred_global_aliases_for_region_id",
                        lambda value: ("CAN-GNS",) if value == "CAN-NS" else ())
    run.normalized_region_ids = ["CAN-NS", "CAN-NS-1209"]
    _, warnings = service._DatasetQueryRun.build_response_payload(run, [], 0)
    correspondence, = [w for w in warnings if w["code"] == "region_correspondence_unavailable"]
    assert correspondence["region_ids"] == ["CAN-NS-1209"]


def test_selected_sources_and_geometry_banks_expose_material_policy_credits(monkeypatch):
    from contracts.mcp_discovery import mcp_pack_source_detail
    from mapmover.runtime import geometry_catalog

    policy = {
        "licenses": ["Public Domain"],
        "attribution": {"lines": ["Source: U.S. Census Bureau."]},
        "citation": {"entries": [{"role": "primary", "parts": {
            "agency": "U.S. Census Bureau", "title": "Selected release",
        }}]},
        "policy_source": "build/catalog/license_permission_crosswalk.csv",
    }
    pack = {"pack_id": "usa_cbp", "pack_version": "1.0.0",
            "sources": [{"source_id": "cbp", "material_policy": policy}]}
    source = mcp_pack_source_detail(pack, source_id="cbp")["source"]
    assert source["citation"]["attribution"] == policy["attribution"]["lines"]
    assert source["citation"]["licenses"] == ["Public Domain"]
    assert source["citation"]["daedalmap"]["version"] == "1.0.0"

    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {"geometry_banks": [
        {"bank_id": "selected", "material_policy": policy},
        {"bank_id": "other", "material_policy": {"licenses": ["CC BY 4.0"]}},
    ]})
    credits = geometry_catalog.geometry_bank_citations({"selected", "unknown"})
    assert [item["bank_id"] for item in credits] == ["selected"]
    result = _tool_result({"geometry_bank_citations": credits})["structuredContent"]
    assert result["provenance"]["licenses"] == ["Public Domain"]
    assert "policy_source" not in str(result)


def test_geometry_bank_citation_limits_credits_to_returned_years(monkeypatch):
    from mapmover.runtime import geometry_catalog

    sources = [dict(source_vintage=str(year), source_url=f"https://example.org/{year}",
                    attribution=f"Source edition {year}") for year in (2021, 2022)]
    bank = {"bank_id": "temporal", "source_licenses": sources,
            "attribution_lines": ["Shared acknowledgement", *[row["attribution"] for row in sources]],
            "citation": {"entries": [
                {"role": "data", "parts": {"title": "Selected shape", "url": row["source_url"]}}
                for row in sources
            ]}}
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {"geometry_banks": [bank]})
    credit, = geometry_catalog.geometry_bank_citations({"temporal"}, source_years_by_bank={"temporal": {2022}})
    assert credit["citation"]["attribution"] == ["Shared acknowledgement", "Source edition 2022"]
    assert [source["url"] for source in credit["citation"]["sources"]] == ["https://example.org/2022"]
    credit, = geometry_catalog.geometry_bank_citations({"temporal"}, source_years_by_bank={"temporal": {2021, 2022}})
    assert len(credit["citation"]["sources"]) == 2


def test_nhc_metric_coverage_is_shared_by_discovery_and_query():
    from contracts.mcp_discovery import mcp_full_pack_detail
    from mapmover.runtime.source_response_semantics import collect_metric_response_contract

    metric = "nhc_reported_direct_deaths"
    source = {"source_id": "hurricanes", "metrics": {metric: {"name": "Direct deaths"}},
              "upstream_sources": [{"source_id": "nhc_atlantic_2024_season_summary"}]}
    pack = mcp_full_pack_detail({"pack_id": "hurricanes", "sources": [source]}, catalog="data",
                                source_metadata=lambda _: source)
    assert pack["metric_availability"][metric]["years"] == [2024]
    assert pack["metric_availability"][metric]["basins"] == ["NA"]
    for year, basins, expected in ((2005, set(), True), (2024, {"EP"}, True), (2024, {"NA", "EP"}, False)):
        query = collect_metric_response_contract("hurricanes", [metric], normalized_time={"value": year},
                                                 load_source_metadata_func=lambda _: source, requested_basins=basins)
        assert query["metric_availability"][metric]["basins"] == ["NA"]
        assert any(w["code"] == "metric_not_covered" for w in query["warnings"]) is expected
        if expected:
            assert query["warnings"][0]["metrics"] == [{
                "metric": metric, "available_start": 2024, "available_end": 2024, "available_basins": ["NA"],
            }]




def test_disaster_discovery_has_source_dates_and_tornado_damage_codebook():
    from contracts.mcp_discovery import mcp_full_pack_detail, mcp_pack_source_detail

    dfo = {"source_id": "floods", "temporal_coverage": {"end": 2024, "granularity": "yearly"},
           "upstream_sources": [{"source_id": "dfo_v090"}]}
    pack = {"pack_id": "floods", "canonical_available_through": 2026,
            "sources": [dfo, {"source_id": "noaa_storm_events_floods"}]}
    details = mcp_full_pack_detail(pack, catalog="data")
    assert details["canonical_available_through"] == "2024-01-06"
    assert details["supplemental_available_through"] == 2026
    source = mcp_pack_source_detail(pack, source_id="floods")
    assert source["source"]["temporal_coverage"]["latest_event_start"] == "2024-01-06"
    assert source["query_contract"]["temporal_coverage"]["latest_event_start"] == "2024-01-06"

    category = "spc_historical_property_damage_category"
    tornadoes = {"pack_id": "tornadoes", "sources": [
        {"source_id": "tornadoes", "metrics": {category: {"name": "Historical damage category"}}}
    ]}
    legend = mcp_full_pack_detail(tornadoes, catalog="data")["metric_codebooks"][category]
    assert len(legend["category_ranges_usd"]) == 9
    assert legend["category_ranges_usd"]["8"] == {"lower_usd": 50_000_000, "upper_usd": 500_000_000}


def test_hurricane_discovery_explains_scope_codes_and_track_identity():
    from contracts.mcp_discovery import mcp_full_pack_detail, mcp_pack_source_detail

    pack = {"pack_id": "hurricanes", "sources": [
        {"source_id": "hurricanes"}, {"source_id": "nhc_season_pdf_impacts"},
        {"source_id": "nhc_tcr_reported_impacts"},
    ]}
    sources = {source["source_id"]: source for source in mcp_full_pack_detail(pack, catalog="data")["sources"]}
    assert "scope_codebook" not in sources["hurricanes"]
    assert sources["nhc_season_pdf_impacts"]["scope_codebook"]["measure_scope"]["US"] == "United States"
    detail = mcp_pack_source_detail(pack, source_id="nhc_tcr_reported_impacts")["source"]
    assert detail == sources["nhc_tcr_reported_impacts"]
    assert detail["scope_codebook"]["reported_scope"]["CA"] == "Canada"
    assert detail["scope_codebook"]["reported_scope"]["VE-R"] == "Sucre, Venezuela"
    assert "ibtracs_event_id" in detail["row_identity"]


def test_hurricane_discovery_supplements_scope_vocabulary_from_release_metadata():
    from contracts.mcp_discovery import mcp_pack_source_detail

    source = "nhc_tcr_reported_impacts"
    detail = mcp_pack_source_detail(
        {"pack_id": "hurricanes", "sources": [{"source_id": source}]}, source_id=source,
        source_metadata=lambda _source: {"scope_codebook": {"reported_scope": {"DM": "Dominica"}}},
    )
    codes = detail["source"]["scope_codebook"]["reported_scope"]
    assert codes["DM"] == "Dominica" and codes["CA"] == "Canada"
