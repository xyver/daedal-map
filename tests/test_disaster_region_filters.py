"""Published USA region IDs must resolve disaster rows bound to Global IDs."""

import asyncio
import hashlib
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pandas as pd
import pytest

from mapmover import api_query_runtime as api
from mapmover import dataset_query_service as query_service
from mapmover.runtime import external_reference_adapters as bridge_api


def test_global_region_id_matches_country_rows_through_reviewed_identity_lookup(tmp_path, monkeypatch):
    global_id = "USA-G166186276B43071933723331-G252423323B46695716253077"
    lookup = tmp_path / "identity.parquet"
    pd.DataFrame([
        (global_id, "USA-CA-075"),
        ("USA-G200001", "USA-CA-099"), ("USA-G200001", "USA-CA-100"),
    ], columns=["baseline_loc_id", "preferred_loc_id"]).to_parquet(lookup, index=False)
    events = tmp_path / "events.parquet"
    pd.DataFrame([("USA-CA-075", 2024, "san-francisco")],
                 columns=["loc_id", "year", "event_id"]).to_parquet(events, index=False)
    monkeypatch.setattr(bridge_api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(bridge_api, "admitted_bridge", lambda _: SimpleNamespace(
        identity_translation_path=lookup.name, identity_translation_sha256=hashlib.sha256(lookup.read_bytes()).hexdigest(),
    ))
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    spec = api.ApiSourceSpec("earthquakes", "earthquakes", events.name, "single_source_events",
                             "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"year"})
    assert bridge_api.administrative_loc_id_aliases([global_id, "USA-CA-075", "USA-CA-099"]) == {
        global_id: "USA-CA-075", "USA-CA-075": global_id,
    }
    assert api.execute_dataset_query(
        spec, select_columns=["event_id"], exact_filters={"year": 2024},
        hierarchical_prefix_filters={"loc_id": [global_id]},
    ) == [{"event_id": "san-francisco"}]


def test_evidence_matched_event_view_becomes_preferred_when_published(monkeypatch):
    pack = "wildfires"
    native, reviewed = "wildfires_events", "wildfire_reviewed_events"
    metrics = {"event_count": object(), "reported_area_hectares": object()}
    monkeypatch.setattr(api, "_get_mcp_pack_source_ids", lambda _pack: [native, reviewed])
    monkeypatch.setattr(api, "get_api_source_spec", lambda _source: SimpleNamespace(
        query_mode="single_source_events", metrics=metrics,
    ))
    monkeypatch.setattr(api, "load_source_metadata", lambda source: {
        "preferred_for_pack_queries": source == reviewed,
    })
    assert api.resolve_pack_sources_for_metrics(pack, ["event_count"])["selected_source_id"] == reviewed
    assert api.resolve_pack_sources_for_metrics(pack, ["reported_area_hectares"])["selected_source_id"] == reviewed
    assert api.resolve_pack_source_for_query(pack, [])["selected_source_id"] == reviewed


def test_shared_count_metric_discovery_selects_the_exact_aggregate_source():
    from contracts.mcp_discovery import mcp_pack_source_detail
    from contracts.mcp_surface import build_tool_definitions
    from mapmover.routes.mcp import _get_data_input_error

    sources = [
        {"source_id": sid, "catalog_surfaces": ["mcp"], "metrics": {"event_count": {"name": "Count"}}}
        for sid in ("tsunamis_events", "tsunami_aggregates")
    ]
    detail = mcp_pack_source_detail({"pack_id": "tsunamis", "sources": sources}, source_id="tsunami_aggregates")
    step = detail["next_step"]
    assert step["tool"] == "get_data"
    assert step["arguments"]["source_id"] == "tsunami_aggregates"
    assert _get_data_input_error(step["arguments"]) is None
    assert _get_data_input_error({**step["arguments"], "source_id": []})
    tool = next(item for item in build_tool_definitions() if item["name"] == "get_data")
    assert "source_id" in tool["inputSchema"]["properties"]
    assert tool["inputSchema"]["properties"]["offset"]["maximum"] == 10000


def test_long_global_ranking_requires_a_bounded_source():
    from mapmover.api_query_scope import build_query_scope, query_scope_rejection

    spec = api.ApiSourceSpec("events", "sample", "events.parquet", "single_source_events",
                             "loc_id", "year", "yearly", {}, set(), set())
    scope = build_query_scope(
        spec, normalized_region_ids=[], normalized_time={"start": 2020, "end": 2026},
        raw_compare_filters=[], normalized_sort=[{"field": "value", "direction": "desc"}],
        requested_sort_count=1, metrics=["value"], limit=10, output_format="rows",
    )
    error = query_scope_rejection(scope)
    assert error["code"] == "query_too_broad"
    assert "available_rows" not in error["details"]["cap_info"]
    assert query_scope_rejection(scope, source_rows=11_109) is None
    assert query_scope_rejection(scope, source_rows=1_000_000)
    assert query_scope_rejection({**scope, "limit": 101}, source_rows=11_109)


def test_metric_sort_places_missing_values_after_ranked_values(tmp_path, monkeypatch):
    events = tmp_path / "events.parquet"
    pd.DataFrame([
        ("missing", None, 4.2), ("lower", 15, 6.8), ("higher", 56_697, 7.8),
    ], columns=["event_id", "reported_total_deaths", "magnitude"]).to_parquet(events, index=False)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    spec = api.ApiSourceSpec("earthquakes_events", "earthquakes", "events.parquet", "single_source_events",
                             "loc_id", "year", "yearly", {}, set(), set())
    rows = api.execute_dataset_query(
        spec, select_columns=["event_id", "reported_total_deaths", "magnitude"],
        sort_items=[("reported_total_deaths", "desc")],
    )
    assert [row["event_id"] for row in rows] == ["higher", "lower", "missing"]


def test_global_metric_ranking_checks_the_filtered_row_count(tmp_path, monkeypatch):
    events = tmp_path / "events.parquet"
    pd.DataFrame({
        "year": [2022] * 50_001, "value": [1] * 50_000 + [100],
        "name": ["Common"] * 50_000 + ["Rare"], "loc_id": ["JPN-G1"] * 50_001,
    }).to_parquet(events, index=False)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    monkeypatch.setattr(query_service, "get_api_analytics_metadata", lambda *_args, **_kwargs: None)

    async def call_blocking(_tool, run, *args, **kwargs):
        return run(*args, **kwargs)

    monkeypatch.setattr(query_service, "run_mcp_blocking", call_blocking)
    run = object.__new__(query_service._DatasetQueryRun)
    run.spec = api.ApiSourceSpec("earthquakes_events", "earthquakes", "events.parquet", "single_source_events",
                                 "loc_id", "year", "yearly", {}, {"name"}, set())
    run.payload = {}
    run.req = None
    run.current_access_lane = lambda **_kwargs: "free"
    run.spec_error = lambda code, message, status, **_kwargs: query_service.JSONResponse({"code": code}, status)
    run.normalized_region_ids = []
    run.normalized_time = {"start": 2000, "end": 2026}
    run.raw_compare_filters = [{"field": "value", "op": ">=", "value": 100}]
    run.normalized_sort = [{"field": "value", "direction": "desc"}]
    run.requested_sort_count = 1
    run.metrics = run.metric_columns = ["value"]
    run.limit = 10
    run.available_start = 2000
    run.available_end = 2026
    run.equals_filters, run.exact_filters, run.in_filters, run.hierarchical_prefix_filters = {}, {}, {}, {}
    run.compare_filters = [("year", ">=", 2000), ("year", "<=", 2026), ("value", ">=", 100)]
    run.selective_scope_rejection = None
    run.selected_dimensions = run.label_columns = []
    run.select_columns = ["value"]
    run.sort_items = [("value", "desc")]
    run.offset = 0
    run.caller_key = "qa:selective-ranking"
    run.caller_identity = SimpleNamespace(is_anonymous=False)
    run.ip_hash = None

    assert run.build_scope() is None
    assert asyncio.run(run.run_query()) == [{"value": 100}]
    run.compare_filters[-1] = ("value", ">=", 1)
    response = asyncio.run(run.run_query())
    assert response.status_code == 400
    assert b"query_too_broad" in response.body

    run.selective_scope_rejection = None
    run.normalized_time = {"start": 1900, "end": 2026}
    run.normalized_region_ids = ["JPN"]
    run.hierarchical_prefix_filters = {"loc_id": ["JPN"]}
    run.available_columns = {"name", "loc_id", "year", "value"}
    run.filters = {"equals": {"name": ["Rare", "Unknown"]}}
    assert run._apply_equals_filters() is None
    assert run.in_filters == {"name": ["Rare", "Unknown"]}
    run.raw_compare_filters = []
    run.compare_filters = [("year", ">=", 1900), ("year", "<=", 2026)]
    assert run.build_scope() is None
    assert asyncio.run(run.run_query()) == [{"value": 100}]

    run.in_filters = {"name": ["Common", "Rare"]}
    response = asyncio.run(run.run_query())
    assert response.status_code == 400
    assert b"query_too_broad" in response.body

    run.normalized_region_ids = [f"R{number}" for number in range(26)]
    assert run.build_scope().status_code == 400

    # A bounded death ranking must keep exactly the original top ten and lookahead.
    run.normalized_region_ids, run.in_filters = [], {}
    run.hierarchical_prefix_filters, run.equals_filters = {}, {}
    events = tmp_path / "deaths.parquet"
    run.metrics = run.metric_columns = run.select_columns = ["reported_deaths"]
    run.sort_items = [("reported_deaths", "desc")]
    run.normalized_sort = [{"field": "reported_deaths", "direction": "desc"}]
    pd.DataFrame({"year": [2022] * 50001, "reported_deaths": [0]*49990 + list(range(1, 12)),
                  "loc_id": ["JPN-G1"] * 50001}).to_parquet(events, index=False)
    assert run.build_scope() is None
    assert [r["reported_deaths"] for r in asyncio.run(run.run_query())] == list(range(11, 0, -1))
    assert run.compare_filters == [("year", ">=", 1900), ("year", "<=", 2026)]
    run.offset = 1
    assert asyncio.run(run.run_query()).status_code == 400
    run.sort_items = [("reported_deaths", "asc")]
    assert run.build_scope().status_code == 400


def test_disaster_result_context():
    warnings = []
    annotate = query_service.annotate_disaster_rows
    annotate("tornado_aggregates", [{"loc_id":"USA","event_count":1705}], warnings)
    assert not warnings
    annotate("tornado_aggregates", [{"loc_id":"USA","deaths":0}]*2, warnings)
    assert [w["code"] for w in warnings] == ["tornado_partial_impacts"]
    rows = [{"cause_code": c} for c in (0, 3, 8, None, 99)]
    rows.append({"max_water_height_m":500, "reported_runups":0})
    annotate("tsunamis_events", rows, warnings)
    assert [r.get("cause_label") for r in rows[:5]] == [
        "Unknown", "Earthquake and Landslide", "Landslide", None, None]
    assert warnings[-1]["code"] == "tsunami_height_without_runups"


def test_disaster_inline_credit_keeps_complete_structured_citation():
    import json
    from mapmover.routes.mcp import _tool_result
    citation = {"daedalmap":{"pack_id":"tornadoes","text":"Tornadoes 1.2.2"},
                "attribution":["NOAA"],"sources":[{"text":"NOAA record"}]}
    result = _tool_result({"capability_id":"dataset_query","citation":citation,"rows":[{"deaths":0}]})
    inline = json.loads(result["content"][0]["text"])
    assert inline["citation"]["attribution"] == ["NOAA"]
    assert inline["citation"]["sources"] == ["NOAA record"]
    assert result["structuredContent"]["citation"] == citation


def test_volcanic_country_attribution_matches_offshore_without_rewriting_anchor(tmp_path, monkeypatch):
    events = tmp_path / "events.parquet"
    pd.DataFrame([
        ("MARINE-XOP", "Tonga", 2021, "offshore"),
        ("MARINE-XOA", "Fiji", 2021, "other-country"),
        ("TON-G1", "Tonga", 2021, "onshore"),
        ("FJI-G1", "Tonga", 2021, "mismatched-land"),
    ], columns=["loc_id", "source_country", "year", "event_id"]).to_parquet(events, index=False)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    spec = api.ApiSourceSpec("volcanoes_events", "volcanoes", "events.parquet", "single_source_events",
                             "loc_id", "year", "yearly", {}, set(), set())
    rows = api.execute_dataset_query(
        spec, select_columns=["event_id", "loc_id"], hierarchical_prefix_filters={"loc_id": ["TON"]},
        include_match_reason=True,
    )
    assert {row["event_id"]: row["loc_id"] for row in rows} == {"offshore": "MARINE-XOP", "onshore": "TON-G1"}
    assert {row["event_id"]: row["matched_via"] for row in rows} == {
        "offshore": "source_country", "onshore": "origin",
    }


def test_eez_country_filters_preserve_anchors_and_prefer_observed_matches(tmp_path, monkeypatch):
    events = tmp_path / "events.parquet"
    areas = tmp_path / "areas.parquet"
    pd.DataFrame([
        ("origin", "JPN-G1", "Japan", None),
        ("offshore", "MARINE-XOP", "Japan", "JPN"),
        ("affected", "MARINE-XOP", "Japan", "JPN"),
        ("source", "MARINE-XOP", "Japan", None),
        ("other", "MARINE-XOP", None, "TON"),
        ("unassigned", "MARINE-XOP", None, None),
        ("land", "FJI-G1", "Japan", "JPN"),
    ], columns=["event_id", "loc_id", "source_country", "eez_country_loc_id"]).to_parquet(events, index=False)
    pd.DataFrame([("affected", "JPN-G1"), ("affected", "JPN-G2")],
                 columns=["event_id", "affected_loc_id"]).to_parquet(areas, index=False)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    spec = api.ApiSourceSpec(
        "earthquakes_events", "earthquakes", "events.parquet", "single_source_events",
        "loc_id", "year", "yearly", {}, set(), set(), affected_area_path=areas,
    )

    def query(regions):
        return api.execute_dataset_query(
            spec, select_columns=["event_id", "loc_id"], hierarchical_prefix_filters={"loc_id": regions},
            include_match_reason=True,
        )

    rows = query(["JPN", "TON"])
    assert len(rows) == 5
    assert {row["event_id"]: (row["loc_id"], row["matched_via"]) for row in rows} == {
        "origin": ("JPN-G1", "origin"),
        "offshore": ("MARINE-XOP", "eez"),
        "affected": ("MARINE-XOP", "affected_area"),
        "source": ("MARINE-XOP", "source_country"),
        "other": ("MARINE-XOP", "eez"),
    }
    assert {row["event_id"] for row in query(["JPN-G1"])} == {"origin", "affected"}
    assert {row["matched_via"] for row in query(["MARINE"])} == {"origin"}


def test_event_regions_report_every_match_without_repeating_events(tmp_path, monkeypatch):
    events = tmp_path / "events.parquet"
    areas = tmp_path / "areas.parquet"
    pd.DataFrame([
        ("cross-border", "MARINE-XOP", "TON"), ("domestic", "JPN-G2", None),
        ("offshore", "MARINE-XOI", "TON"),
    ], columns=["event_id", "loc_id", "eez_country_loc_id"]).to_parquet(events, index=False)
    pd.DataFrame([
        ("cross-border", "JPN-G1"), ("cross-border", "JPN-G2"), ("cross-border", "NZL-G1"),
    ], columns=["event_id", "affected_loc_id"]).to_parquet(areas, index=False)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    spec = api.ApiSourceSpec(
        "earthquakes_events", "earthquakes", "events.parquet", "single_source_events",
        "loc_id", "year", "yearly", {}, set(), set(), affected_area_path=areas,
    )
    rows = api.execute_dataset_query(
        spec, select_columns=["event_id", "loc_id"],
        hierarchical_prefix_filters={"loc_id": ["TON", "JPN", "NZL", "GBR"]},
        include_match_reason=True, include_matched_region_ids=True,
    )
    by_id = {row["event_id"]: row for row in rows}
    assert len(rows) == len(by_id) == 3
    assert list(by_id["cross-border"]["matched_region_ids"]) == ["TON", "JPN", "NZL"]
    assert list(by_id["offshore"]["matched_region_ids"]) == ["TON"]
    assert list(by_id["domestic"]["matched_region_ids"]) == ["JPN"]
    assert by_id["cross-border"]["loc_id"] == "MARINE-XOP"
    assert by_id["cross-border"]["matched_via"] == "affected_area"


def test_volcano_lookup_accepts_standard_name_order_and_diacritics(tmp_path, monkeypatch):
    events = tmp_path / "volcanoes.parquet"
    pd.DataFrame([
        ("1", "Chichon, El"), ("2", "Ruiz, Nevado del"), ("3", "St. Helens"), ("4", "Ruiz del Norte"), ("5", "Taal"),
    ], columns=["event_id", "volcano_name"]).to_parquet(events, index=False)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    spec = api.ApiSourceSpec(
        "volcanoes_events", "volcanoes", "events.parquet", "single_source_events",
        "loc_id", "year", "yearly", {}, set(), set(),
    )
    rows = api.execute_dataset_query(
        spec, select_columns=["event_id", "volcano_name"], exact_filters={"volcano_name": "El Chichón"},
    )
    assert rows == [{"event_id": "1", "volcano_name": "Chichon, El"}]
    selected = api.execute_dataset_query(
        spec, select_columns=["event_id"], in_filters={"volcano_name": ["Nevado del Ruiz", "Mount St Helens", "Taal Volcano", "Chichon"]},
    )
    assert {row["event_id"] for row in selected} == {"1", "2", "3", "5"}


def test_compare_can_use_a_published_metric_omitted_from_the_response():
    run = object.__new__(query_service._DatasetQueryRun)
    metrics = {
        "vei_max": api.ApiMetricSpec("vei_max", "vei_max", "VEI"),
        "deaths": api.ApiMetricSpec("deaths", "reported_deaths", "Deaths"),
    }
    run.spec = api.ApiSourceSpec(
        "volcanoes_events", "volcanoes", "events.parquet", "single_source_events",
        "loc_id", "year", "yearly", metrics, set(), set(),
    )
    run.available_columns = {"vei_max", "reported_deaths"}
    run.metrics = ["vei_max"]
    run.filters = {"compare": [{"field": "deaths", "op": ">=", "value": 1000}]}
    run.compare_filters = []
    assert run._apply_compare_filters() is None
    assert run.compare_filters == [("reported_deaths", ">=", 1000)]


@pytest.mark.parametrize("field", ["name", "storm_name", "station_name"])
def test_name_filters_are_literal_case_insensitive_and_ids_stay_exact(tmp_path, monkeypatch, field):
    path = tmp_path / "sample.parquet"
    pd.DataFrame([("a", "Mélissa"), ("A", "MÉLISSA"), ("c", "Melissa"), ("d", "A_%")],
                 columns=["event_id", field]).to_parquet(path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _: path)
    spec = api.ApiSourceSpec("sample", "sample", path.name, "single_source_events",
                             "loc_id", "year", "yearly", {}, {field, "event_id"}, set())
    def ids(**kw):
        return sorted(r["event_id"] for r in api.execute_dataset_query(spec, select_columns=["event_id"], **kw))
    assert ids(exact_filters={field: "méLISSA"}) == ["A", "a"]
    assert ids(in_filters={field: ["méLISSA", "a_%"]}) == ["A", "a", "d"]
    assert ids(compare_filters=[(field, "=", "MÉLISSA")]) == ["A", "a"]
    assert ids(exact_filters={"event_id": "a"}) == ids(in_filters={"event_id": ["a"]}) == ["a"]


def test_affected_summary_precedes_country_pagination(tmp_path, monkeypatch):
    from mapmover.runtime import event_payload_service as service
    rows = [("storm", "ABW", "wind"), ("storm", "JAM-A", "wind"), ("storm", "JAM-A", "rain"),
            ("storm", "JAM-B", "wind"), ("other", "CAN", "wind")]
    pd.DataFrame(rows, columns=["event_id", "affected_loc_id", "impact_type"]).to_parquet(tmp_path / "event_areas.parquet")
    monkeypatch.setattr(service, "_resolve_exact_event_parquet_for_candidate", lambda _: (tmp_path / "events.parquet", {}))
    monkeypatch.setattr(service, "annotate_disaster_rows", lambda *a, **kw: None)
    def page(**kw):
        return service._event_affected_places({"pack_id": "hurricanes"}, "storm", limit=1, **kw)
    first = page()
    assert first["places"][0]["affected_loc_id"] == "ABW"
    assert first["country_summary"] == [{"iso3": "ABW", "country_name": "Aruba", "places": 1, "records": 1, "country_level_records": 1},
                                        {"iso3": "JAM", "country_name": "Jamaica", "places": 2, "records": 3, "country_level_records": 0}]
    jamaica = page(country="jam")
    assert jamaica["country_summary"] == first["country_summary"]
    assert jamaica["places"][0]["affected_loc_id"] == "JAM-A"
    assert page(country="JAM", offset=2)["places"][0]["affected_loc_id"] == "JAM-B"
    assert page(country="CAN")["places"] == []
    with pytest.raises(ValueError):
        page(country="J%")


@pytest.mark.parametrize("real", [[], ["MAR", "MAR-01", "MAR-02"]])
def test_marine_and_longer_scopes_do_not_collide_with_iso3(tmp_path, monkeypatch, real):
    from mapmover.runtime import event_payload_service as service
    ids = ["MARINE-XOA", "MARINE-XOA-SEA", "MARINE-XOA", "USAEXTRA-X", "USA-CO", *real]
    pd.DataFrame({"event_id": ["storm"] * len(ids), "affected_loc_id": ids}).to_parquet(tmp_path / "event_areas.parquet")
    monkeypatch.setattr(service, "_resolve_exact_event_parquet_for_candidate", lambda _: (tmp_path / "events.parquet", {}))
    monkeypatch.setattr(service, "annotate_disaster_rows", lambda *a, **kw: None)
    def page(country):
        return service._event_affected_places({"pack_id": "hurricanes"}, "storm", limit=10, country=country)
    result = page("MAR")
    assert [r["affected_loc_id"] for r in result["places"]] == real
    assert [r["iso3"] for r in result["country_summary"]] == (["MAR", "USA"] if real else ["USA"])
    assert result["other_scope_summary"][0] == {"scope_id": "MARINE", "places": 2, "records": 3}
    assert [r["affected_loc_id"] for r in page("USA")["places"]] == ["USA-CO"]


def test_affected_places_have_stable_pages_and_keep_selected_source(tmp_path, monkeypatch):
    from mapmover.runtime import event_payload_service as service

    source = tmp_path / "selected"
    source.mkdir()
    pd.DataFrame([
        ("test-event", "USA-G3", "wind"),
        ("test-event", "USA-G1", "wind"),
        ("test-event", "USA-G2", "wind"),
    ], columns=["event_id", "affected_loc_id", "impact_type"]).to_parquet(source / "event_areas.parquet")
    legacy = tmp_path / "disasters" / "event_areas"
    legacy.mkdir(parents=True)
    pd.DataFrame([("test-event", "USA-G4")], columns=["event_id", "affected_loc_id"]).to_parquet(
        legacy / "hurricanes.parquet"
    )
    monkeypatch.setattr(service, "GLOBAL_DIR", tmp_path)
    monkeypatch.setattr(service, "_resolve_exact_event_parquet_for_candidate",
                        lambda _: (source / "events.parquet", {}))
    candidate = {"pack_id": "hurricanes", "source_id": "hurricanes"}
    first = service._event_affected_places(candidate, "test-event", limit=2)
    second = service._event_affected_places(candidate, "test-event", limit=2, offset=first["next_offset"])
    beyond = service._event_affected_places(candidate, "test-event", limit=2, offset=3)
    assert [row["affected_loc_id"] for row in [*first["places"], *second["places"]]] == [
        "USA-G1", "USA-G2", "USA-G3",
    ]
    assert second["next_offset"] is None
    assert beyond["places"] == []


def test_disaster_event_count_keeps_stored_location_and_physical_counts_filter(tmp_path, monkeypatch):
    from dataclasses import replace

    path = tmp_path / "events.parquet"
    aggregate_path = tmp_path / "yearly.parquet"
    monkeypatch.setattr(api, "get_source_parquet_path", lambda source: (
        path if source.query_mode == "single_source_events" else aggregate_path
    ))
    spec = api.ApiSourceSpec(
        "tsunamis_events", "tsunamis", "events.parquet", "single_source_events",
        "loc_id", "year", "yearly", {"event_count": api.ApiMetricSpec("event_count", "event_count", "")},
        set(), set(),
    )
    pd.DataFrame([("NZL-G1", 2011, "event-a")], columns=["loc_id", "year", "event_id"]).to_parquet(path, index=False)
    columns = ["loc_id", "year", "event_id", "event_count"]
    unfiltered = api.execute_dataset_query(spec, select_columns=columns)
    assert unfiltered[0]["loc_id"] == "NZL-G1"
    assert api.execute_dataset_query(
        spec, select_columns=columns, hierarchical_prefix_filters={"loc_id": ["NZL"]},
    ) == unfiltered
    affected = tmp_path / "affected.parquet"
    pd.DataFrame([("event-a", "AUS-G1")], columns=["event_id", "affected_loc_id"]).to_parquet(
        affected, index=False
    )
    attributed = api.execute_dataset_query(
        replace(spec, affected_area_path=affected), select_columns=columns,
        hierarchical_prefix_filters={"loc_id": ["NZL", "AUS", "JPN"]},
        include_match_reason=True, include_matched_region_ids=True,
    )
    assert len(attributed) == 1
    assert attributed[0]["loc_id"] == "NZL-G1"
    assert attributed[0]["event_count"] == 1
    assert list(attributed[0]["matched_region_ids"]) == ["AUS", "NZL"]

    pd.DataFrame([("NZL-G1", 2011, 4), ("NZL-G2", 2011, 2)],
                 columns=["loc_id", "year", "event_count"]).to_parquet(aggregate_path, index=False)
    aggregate = replace(spec, source_id="tsunami_aggregates", query_mode="single_source")
    assert api.execute_dataset_query(
        aggregate, select_columns=["loc_id", "event_count"], compare_filters=[("event_count", ">", 2)],
    ) == [{"loc_id": "NZL-G1", "event_count": 4}]


@pytest.mark.parametrize("remote_optional_missing", [False, True])
def test_exact_event_reads_release_affected_places(tmp_path, monkeypatch, remote_optional_missing):
    from mapmover.runtime import event_payload_service as detail

    event_path = tmp_path / "data" / "sources" / "hurricanes" / "events.parquet"
    area_path = api.release_affected_area_path(event_path, "hurricanes")
    area_path.parent.mkdir(parents=True)
    pd.DataFrame([("ian", "USA-G1", "wind"), ("ian", "USA-G2", "wind")],
                 columns=["event_id", "affected_loc_id", "impact_type"]).to_parquet(area_path, index=False)
    monkeypatch.setattr(detail, "_resolve_exact_event_parquet_for_candidate", lambda _: (event_path, None))
    if remote_optional_missing:
        read_rows = detail.select_rows
        def read_cloud_rows(path, **kwargs):
            if path == event_path.parent / "event_areas.parquet":
                raise duckdb.HTTPException("HTTP HEAD error (HTTP 404 Not Found)")
            return read_rows(path, **kwargs)

        monkeypatch.setattr(detail, "parquet_available", lambda _: True)
        monkeypatch.setattr(detail, "select_rows", read_cloud_rows)
    result = detail._event_affected_places({"pack_id": "hurricanes", "source_id": "hurricanes"}, "ian", limit=10)
    assert result["available"]
    assert {row["affected_loc_id"] for row in result["places"]} == {"USA-G1", "USA-G2"}


def test_published_hurricane_exact_lookup_prefers_selected_catalog(tmp_path, monkeypatch):
    from mapmover.runtime import event_catalog_search as search

    catalog = {"sources": [{
        "pack_id": "hurricanes", "source_id": "hurricanes", "data_type": "events",
        "path": "data/releases/hurricanes/1.2.0/data/sources/hurricanes",
    }]}
    candidate, = search._catalog_event_sources_for_pack("hurricanes", catalog=catalog)
    installed = tmp_path / "data/releases/hurricanes/1.2.0/data/sources/hurricanes/events.parquet"
    monkeypatch.setattr(search, "_resolve_exact_event_parquet", lambda source: (installed, {}) if source == "hurricanes" else None)
    assert search._resolve_exact_event_parquet_for_candidate(candidate) == (installed, {})


def test_disaster_subnational_filters_use_pinned_global_crosswalk(tmp_path, monkeypatch):
    lookup = tmp_path / "geometry" / "preferred_lookup.parquet"
    lookup.parent.mkdir(parents=True)
    pd.DataFrame([
        ("USA-G-OK", "USA-OK"),
        ("USA-G-OK-031", "USA-OK-031"),
        ("USA-G-FL", "USA-FL"),
        ("USA-G-FL-057", "USA-FL-057"),
        ("CAN-GNS", "CAN-NS"),
        ("CAN-GHALIFAX", "CAN-NS-1209"),
        ("CAN-GALBERTA", "CAN-AB-4806"),
        ("MEX-GCITY", "MEX-09"),
    ], columns=["baseline_loc_id", "preferred_loc_id"]).to_parquet(lookup, index=False)
    events = tmp_path / "events.parquet"
    pd.DataFrame([
        ("USA-G-OK-031", 2024, "tornado"),
        ("USA-G-FL-057", 2024, "hurricane"),
        ("CAN-GHALIFAX", 2024, "fire"),
        ("MEX-GCITY", 2024, "quake"),
    ], columns=["loc_id", "year", "event_id"]).to_parquet(events, index=False)

    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    monkeypatch.setattr(bridge_api, "get_external_adapter", lambda _system: object())
    monkeypatch.setattr(bridge_api, "admitted_bridge", lambda _adapter: SimpleNamespace(
        identity_translation_path="geometry/preferred_lookup.parquet"))
    api._global_aliases_for_preferred_loc_id.cache_clear()
    try:
        for pack, region, expected in [
            ("tornadoes", "USA-OK", "tornado"),
            ("tornadoes", "USA-OK-031", "tornado"),
            ("hurricanes", "USA-FL", "hurricane"),
            ("hurricanes", "USA-FL-057", "hurricane"),
            ("wildfires", "CAN-NS", "fire"),
            ("wildfires", "CAN-NS-1209", "fire"),
            ("earthquakes", "MEX-09", "quake"),
        ]:
            spec = api.ApiSourceSpec(pack, pack, "events.parquet", "single_source_events",
                                     "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"year"})
            rows = api.execute_dataset_query(
                spec, select_columns=["event_id"], exact_filters={"year": 2024},
                hierarchical_prefix_filters={"loc_id": [region]},
            )
            assert rows == [{"event_id": expected}]
    finally:
        api._global_aliases_for_preferred_loc_id.cache_clear()
from mapmover.runtime.api_contract_normalization import normalize_machine_region_ids


def test_published_marine_composite_loc_id_is_accepted():
    loc_id = "MARINE-MRG23621-MRG23628-MRG23635-MRG24086"
    assert normalize_machine_region_ids([loc_id]) == ([loc_id], None)
    assert normalize_machine_region_ids(["MARINE"]) == (["MARINE"], None)
    assert normalize_machine_region_ids(["MARINE-"])[1] is not None


def test_explicit_source_is_allowed_when_bound_to_its_pack(monkeypatch):
    spec = api.ApiSourceSpec(
        "tsunami_aggregates", "tsunamis", "yearly.parquet", "single_source",
        "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"loc_id", "year"},
    )
    monkeypatch.setattr(query_service, "get_api_source_spec", lambda source_id: spec if source_id == spec.source_id else None)
    run = object.__new__(query_service._DatasetQueryRun)
    run.req = SimpleNamespace(state=SimpleNamespace())
    run.payload = {
        "pack_id": "tsunamis",
        "source_id": "tsunami_aggregates",
        "metrics": ["event_count"],
        "filters": {"time": {"value": 2011}},
    }
    run.request_id = None

    assert run.resolve_source() is None
    assert run.source_id == "tsunami_aggregates"
    assert run.pack_id == "tsunamis"


def test_release_envelope_event_sources_discover_packaged_affected_areas(tmp_path, monkeypatch):
    source = tmp_path / "data" / "sources" / "earthquakes_events" / "events.parquet"
    source.parent.mkdir(parents=True)
    pd.DataFrame([("MARINE-XOP", 2011, "quake-1")], columns=["loc_id", "year", "event_id"]).to_parquet(source, index=False)
    areas = tmp_path / "data" / "packs" / "earthquakes" / "data" / "locations" / "event_areas.parquet"
    areas.parent.mkdir(parents=True)
    pd.DataFrame([("quake-1", "JPN")], columns=["event_id", "affected_loc_id"]).to_parquet(areas, index=False)
    monkeypatch.setattr(api, "get_source_path", lambda _source_id: str(source.parent))
    metadata = {
        "pack_id": "earthquakes", "location_field": "loc_id", "time_field": "year",
        "runtime_primary_file": "events.parquet", "data_type": "events",
        "temporal_coverage": {"field": "year", "granularity": "yearly"},
    }
    spec = api._build_dynamic_source_spec(
        "earthquakes_events", catalog_source=metadata, metadata_override=metadata,
        parquet_path_override=source,
    )
    assert spec is not None
    assert spec.affected_area_path == areas
    rows = api.execute_dataset_query(spec, select_columns=["loc_id", "event_id"], exact_filters={"year": 2011}, hierarchical_prefix_filters={"loc_id": ["JPN"]})
    assert rows == [{"loc_id": "MARINE-XOP", "event_id": "quake-1"}]


def test_hurricane_affected_area_filter_keeps_one_row_per_storm(tmp_path, monkeypatch):
    lookup = tmp_path / "geometry" / "preferred_lookup.parquet"
    lookup.parent.mkdir(parents=True)
    pd.DataFrame([
        ("USA-G-FL", "USA-FL"),
        ("USA-G-FL-057", "USA-FL-057"),
    ], columns=["baseline_loc_id", "preferred_loc_id"]).to_parquet(lookup, index=False)
    events = tmp_path / "events.parquet"
    pd.DataFrame([
        ("2024216N20284", "CUB-G-ANCHOR", 2024),
        ("2024268N17278", "USA-G-FL-057", 2024),
    ], columns=["event_id", "loc_id", "year"]).to_parquet(events, index=False)
    areas = tmp_path / "event_areas.parquet"
    pd.DataFrame([
        ("2024216N20284", "USA-G-FL-057"),
        ("2024216N20284", "USA-G-FL"),
        ("2024268N17278", "USA-G-FL-057"),
    ], columns=["event_id", "affected_loc_id"]).to_parquet(areas, index=False)

    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    monkeypatch.setattr(bridge_api, "get_external_adapter", lambda _system: object())
    monkeypatch.setattr(bridge_api, "admitted_bridge", lambda _adapter: SimpleNamespace(
        identity_translation_path="geometry/preferred_lookup.parquet"))
    api._global_aliases_for_preferred_loc_id.cache_clear()
    try:
        spec = api.ApiSourceSpec(
            "hurricanes", "hurricanes", "events.parquet", "single_source_events",
            "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"year"},
            affected_area_path=areas,
        )
        rows = api.execute_dataset_query(
            spec, select_columns=["event_id"], exact_filters={"year": 2024},
            hierarchical_prefix_filters={"loc_id": ["USA-FL"]},
        )
        assert {row["event_id"] for row in rows} == {"2024216N20284", "2024268N17278"}
        assert len(rows) == 2
        count_spec = api.ApiSourceSpec(
            "hurricanes", "hurricanes", "events.parquet", "single_source_events",
            "loc_id", "year", "yearly", {"event_count": api.ApiMetricSpec("event_count", "event_count", "")},
            {"loc_id", "year"}, {"year"}, affected_area_path=areas,
        )
        counted = api.execute_dataset_query(
            count_spec, select_columns=["event_id", "loc_id", "event_count"], exact_filters={"year": 2024},
            hierarchical_prefix_filters={"loc_id": ["USA-FL"]}, include_match_reason=True,
        )
        assert {row["event_id"]: (row["matched_via"], row["event_count"]) for row in counted} == {
            "2024216N20284": ("affected_area", 1),
            "2024268N17278": ("origin", 1),
        }
        assert api.execute_dataset_query(
            spec, select_columns=[], exact_filters={"year": 2024},
            hierarchical_prefix_filters={"loc_id": ["USA-FL"]}, count_only=True,
        ) == [{"row_count": 2}]
    finally:
        api._global_aliases_for_preferred_loc_id.cache_clear()
