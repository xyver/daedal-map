"""Synthetic event totals use the same predicates as paged event lists."""

import asyncio

import pandas as pd
import pytest
from starlette.requests import Request

from mapmover import api_query_runtime as api
from mapmover import dataset_query_service as service


@pytest.fixture
def event_query(tmp_path, monkeypatch):
    monkeypatch.setattr("mapmover.data_loading.get_api_catalog_pack", lambda _: {
        "product_policy": {"pricing": "free", "query_profile": "event_data"},
    })
    events = tmp_path / "events.parquet"
    areas = tmp_path / "areas.parquet"
    pd.DataFrame([
        ("A", "USA-OK-001", 2020, 2),
        ("B", "USA-TX-001", 2025, 3),
        ("C", "USA-OK-005", 2025, 1),
        ("D", "USA-TX-001", 2025, 4),
        ("E", "USA-OK-001", 2019, 4),
    ], columns=["event_id", "loc_id", "year", "max_scale"]).to_parquet(events)
    pd.DataFrame([
        ("A", "USA-OK-001"), ("B", "USA-OK-001"), ("B", "USA-OK-005"),
    ], columns=["event_id", "affected_loc_id"]).to_parquet(areas)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _: events)
    monkeypatch.setattr(api, "_preferred_global_aliases_for_region_id", lambda _: ())
    monkeypatch.setattr(service, "load_source_metadata", lambda _: {})
    spec = api.ApiSourceSpec(
        "tornadoes", "tornadoes", events.name, "single_source_events", "loc_id", "year", "yearly",
        {key: api.ApiMetricSpec(key, key, "") for key in ("event_count", "max_scale")},
        {"loc_id", "year"}, {"year", "event_count", "max_scale"},
        affected_area_path=areas, analysis_dimensions={"year": api.ApiAnalysisDimensionSpec("year", "year")},
    )

    def query(metric="event_count", **options):
        request = Request({"type": "http", "headers": [], "client": ("127.0.0.1", 1234)})
        request.state.mcp_facade_pack_id = "free/data"
        run = service._DatasetQueryRun(request, {"limit": 1, **options})
        run.spec = spec
        run.available_columns = api.get_api_source_columns(spec)
        run.metrics = run.metric_columns = [metric]
        run.normalized_region_ids = ["USA-OK"]
        run.hierarchical_prefix_filters = {"loc_id": run.normalized_region_ids}
        run.compare_filters = [("year", ">=", 2020), ("year", "<=", 2025)]
        for stage in (run.parse_aggregation, run.parse_limit, run.parse_sort):
            assert stage() is None
        run.plan_select_columns()
        return run

    return query


def test_total_precedes_limit_and_counts_overlapping_areas_once(event_query):
    run = event_query()
    rows = asyncio.run(run.run_query())
    assert run.shape_rows(rows) == ([{"event_count": 3}], 0)
    assert not run.event_identity_columns
    run.compare_filters.append(("max_scale", ">=", 3))
    assert asyncio.run(run.run_query()) == [{"event_count": 1}]
    run.compare_filters.append(("max_scale", ">", 4))
    assert asyncio.run(run.run_query()) == [{"event_count": 0}]


def test_grouped_count_and_event_list_retain_their_grain(event_query):
    grouped = event_query(aggregation={"dimensions": ["year"]})
    rows, _ = grouped.shape_rows(asyncio.run(grouped.run_query()))
    assert rows == [
        {"dimensions": {"year": 2020}, "event_count": 1},
        {"dimensions": {"year": 2025}, "event_count": 2},
    ]
    listed = event_query("max_scale")
    rows, _ = listed.shape_rows(asyncio.run(listed.run_query()))
    assert len(rows) == listed.limit + 1
    assert [row["event_id"] for row in rows] == ["A", "B"]
    assert rows[1]["matched_via"] == "affected_area"


def test_scalar_count_rejects_paging_and_row_sort(event_query):
    run = event_query()
    run.spec_error = lambda code, *_args, **_kwargs: code
    run.payload["offset"] = 1
    assert run.parse_limit() == "invalid_offset"
    run.payload["sort"] = [{"field": "year", "direction": "asc"}]
    assert run.parse_sort() == "invalid_sort_field"


def test_zero_count_keeps_missing_correspondence_warning(event_query, monkeypatch):
    run = event_query()
    monkeypatch.setattr(service, "_source_material_record", lambda _: {})
    monkeypatch.setattr(service, "_pack_material_record", lambda _: {})
    payload, warnings = run.build_response_payload([{"event_count": 0}], 0)
    assert payload["row_count"] == 1 and not payload["truncated"]
    assert payload["aggregation"]["count_basis"] == "matching_event_rows"
    assert "incomplete" in payload["aggregation"]["coverage_warning"]
    assert "affected areas" in payload["aggregation"]["region_match"]
    assert payload["coverage_status"] == "region_correspondence_unavailable"
    assert "cannot establish zero" in payload["coverage_note"]
    assert "region_correspondence_unavailable" in {warning["code"] for warning in warnings}


@pytest.mark.parametrize("reasons", [["origin"] * 6, ["origin", "affected_area"], ["affected_area"]])
def test_quake_match_scope_describes_only_returned_rows(event_query, monkeypatch, reasons):
    from dataclasses import replace
    run = event_query("max_scale")
    run.spec = replace(run.spec, pack_id="earthquakes", source_id="earthquakes_events")
    monkeypatch.setattr(service, "_source_material_record", lambda _: {})
    monkeypatch.setattr(service, "_pack_material_record", lambda _: {})
    payload, _ = run.build_response_payload([{"matched_via": reason} for reason in reasons], 0)
    assert payload["page_match_counts"] == {reason: reasons.count(reason) for reason in reasons}
    assert ("only epicentres" in payload["location_basis"]) == (set(reasons) == {"origin"})


def test_exact_match_evidence_and_direct_http_rows_remain_available(event_query):
    run = event_query()
    run.exact_filters["event_id"] = "A"
    assert run.parse_aggregation() is None and not run.event_total
    run.exact_filters.clear()
    del run.req.state.mcp_facade_pack_id
    assert run.parse_aggregation() is None and not run.event_total
