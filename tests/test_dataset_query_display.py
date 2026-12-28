"""Shared Explore/MCP query behavior on deterministic local Parquet fixtures."""

import duckdb
import pandas as pd
import pytest

from mapmover import api_query_runtime as api, duckdb_helpers
from mapmover.execution import dataset_query_display as display


@pytest.fixture
def source(tmp_path, monkeypatch):
    path = tmp_path / "data.parquet"
    pd.DataFrame({"loc_id": ["FRA", "FRA", "JPN"], "year": [2023, 2024, 2024],
                  "gdp": [1.0, 2.0, 3.0]}).to_parquet(path, index=False)
    metadata = {"source_id": "test_metric", "pack_id": "test_pack", "geographic_level": "admin_0",
                "runtime_primary_file": "data.parquet", "metrics": {"gdp": {}},
                "temporal_coverage": {"field": "year", "granularity": "yearly"}}
    spec = api.ApiSourceSpec("test_metric", "test_pack", "data.parquet", "single_source",
                             "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"year"})
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: path)
    monkeypatch.setattr(display, "get_source_parquet_path", lambda _spec: path)
    monkeypatch.setattr(display, "get_api_source_columns", lambda _spec: set(pd.read_parquet(path).columns))
    monkeypatch.setattr(display, "load_source_metadata", lambda _source: metadata)
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone='UTC'")  # Match the runtime connection.
        monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: False)
        monkeypatch.setattr(duckdb_helpers, "_get_thread_connection", lambda: connection)
        yield spec, path, metadata


def test_display_and_dataset_query_agree(source):
    spec, path, _ = source
    fields = ["loc_id", "year", "gdp"]
    expected = api.execute_dataset_query(spec, select_columns=fields, exact_filters={"year": 2024},
                                        hierarchical_prefix_filters={"loc_id": ["FRA"]})
    actual = display.query_display_rows(spec, path, columns=fields,
                                        exact_filters={"year": 2024, "geo_level": "admin_0"},
                                        starts_with_filters={"loc_id": "FRA"})
    assert actual.to_dict("records") == expected == [{"loc_id": "FRA", "year": 2024, "gdp": 2.0}]


def test_wrong_declared_geography_rejected(source):
    spec, path, _ = source
    with pytest.raises(ValueError, match="Requested geography"):
        display.query_display_rows(spec, path, columns=["loc_id"], exact_filters={"geo_level": "admin_1"})


def test_physical_geography_still_filters_rows(source):
    spec, path, _ = source
    frame = pd.read_parquet(path)
    frame["geo_level"] = ["admin_0", "admin_1", "admin_0"]
    frame.to_parquet(path, index=False)
    result = display.query_display_rows(spec, path, columns=["loc_id"], exact_filters={"geo_level": "admin_1"})
    assert result["loc_id"].tolist() == ["FRA"]


@pytest.mark.parametrize("filters", [{"exact_filters": {"absent": 1}},
    {"in_filters": {"absent": [1]}}, {"compare_filters": [("absent", ">", 1)]},
    {"starts_with_filters": {"absent": "F"}}])
def test_missing_filter_never_disappears(source, filters):
    spec, path, _ = source
    with pytest.raises(ValueError, match="filter columns"):
        display.query_display_rows(spec, path, columns=["loc_id"], **filters)


def test_count_matches_filter_without_row_limit(source):
    spec, path, _ = source
    assert display.count_display_rows(spec, path, exact_filters={"year": 2024}, limit=1) == 2
    assert display.count_display_rows(spec, path, in_filters={"loc_id": []}) == 0
    assert display.count_display_rows(spec, path, exact_filters={"year": 1900}) == 0


def test_wrong_file_rejected(source):
    spec, path, _ = source
    with pytest.raises(ValueError, match="differs"):
        display.query_display_rows(spec, path.with_name("other.parquet"), columns=["loc_id"])


def test_empty_projection_rejected(source):
    spec, path, _ = source
    with pytest.raises(ValueError, match="No requested"):
        display.query_display_rows(spec, path, columns=["absent"])


def test_explore_admission_does_not_grant_api_admission(source, monkeypatch):
    _spec, path, metadata = source
    monkeypatch.setattr(api, "load_catalog", lambda: {"sources": [metadata]})
    monkeypatch.setattr(api, "load_source_metadata", lambda _id: metadata)
    monkeypatch.setattr(api, "get_source_path", lambda _id: path.parent)
    monkeypatch.setattr(api, "_catalog_api_source", lambda _id: None)
    assert api.get_explore_source_spec("test_metric").source_id == "test_metric"
    assert api.get_explore_source_spec("unpublished") is None
    assert api.get_api_source_spec("test_metric") is None


@pytest.mark.parametrize("failure", ["load", "metric"])
def test_failed_metric_item_is_not_partial_success(failure):
    from inspect import signature
    from unittest.mock import Mock
    from mapmover.execution.item_processing import process_metric_items
    kwargs = {name: Mock() for name in signature(process_metric_items).parameters}
    loader = Mock(side_effect=ValueError("private/path")) if failure == "load" else Mock(
        return_value=(pd.DataFrame({"geo_level": ["admin_0"]}), {}))
    kwargs.update(order={}, items=[{"source_id": "broken", "metric": "gdp"},
                                   {"source_id": "later", "metric": "gdp"}],
                  temporal_mode=False, requested_geo_levels=set(),
                  normalize_year_filters_func=lambda _item: (2024, None, None),
                  normalize_geo_level_func=lambda _level: None,
                  load_order_item_dataframe_func=loader,
                  find_metric_column_func=lambda *_args, **_kwargs: None)
    result = process_metric_items(**kwargs)["early_result"]
    assert result["type"] == "error"
    assert result["error_code"] == ("metric_source_load_failed" if failure == "load" else "metric_column_unavailable")
    assert result["source_id"] == "broken"
    assert "private/path" not in result["message"]
    assert loader.call_count == 1


def test_missing_selected_geometry_is_an_explicit_error():
    from inspect import signature
    from unittest.mock import Mock
    from mapmover.execution.response_builder import build_metrics_response
    kwargs = {name: Mock() for name in signature(build_metrics_response).parameters}
    kwargs.update(order={}, items=[], summary="", temporal_mode=False,
                  geo_levels={"admin_0"}, requested_geo_levels=set(), sources_used={},
                  boxes={}, year_data={}, loc_level_map={}, location_features=[],
                  all_region_codes=set(), special_geometry_levels=set(), all_years=set(),
                  load_global_countries_func=lambda _ids: None)
    result = build_metrics_response(**kwargs)
    assert result["type"] == "error"
    assert result["error_code"] == "metric_geometry_unavailable"


@pytest.mark.parametrize("static", [False, True])
def test_installed_spec_is_shared_without_leaking_into_api(source, monkeypatch, static):
    _spec, path, metadata = source
    declared = {**metadata, "temporal_coverage": {"kind": "static"}} if static else metadata
    monkeypatch.setattr(api, "_catalog_api_source", lambda _id: None)
    spec = api.build_installed_source_spec("test_metric", catalog_source=metadata,
                                           metadata=declared, parquet_path=path)
    assert spec.source_id == "test_metric"
    assert spec.local_parquet_path == str(path)
    assert spec.time_field == (None if static else "year")
    assert api.get_api_source_spec("test_metric") is None
    assert "test_metric" not in api.API_SOURCE_SPECS
    assert "test_metric" not in api.SUPPORTED_DYNAMIC_SOURCES


def test_research_local_spec_delegates_without_changing_selected_file(source, monkeypatch):
    import importlib.util
    from pathlib import Path
    _spec, path, metadata = source
    module_path = Path(__file__).parents[1] / "tools/research-mcp/research_mcp_module.py"
    module_spec = importlib.util.spec_from_file_location("research_query_test", module_path)
    research = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(research)
    monkeypatch.setattr(research, "_local_override_active", lambda: True)
    monkeypatch.setattr(research, "_local_entry_by_source_id", lambda _id: metadata)
    monkeypatch.setattr(research, "_local_source_metadata", lambda _entry: metadata)
    monkeypatch.setattr(research, "_local_source_dir", lambda _entry: path.parent)
    monkeypatch.setattr(research, "_local_primary_parquet", lambda *_args: path)
    result = research._local_source_spec("test_metric")
    assert result.local_parquet_path == str(path)
    assert result.metrics["gdp"].column == "gdp"
    assert "test_metric" not in api.API_SOURCE_SPECS


def test_event_count_synthetic_display_and_physical_aggregate(tmp_path, monkeypatch):
    yearly_path = tmp_path / "yearly.parquet"
    event_path = tmp_path / "events.parquet"
    pd.DataFrame({"loc_id": ["FRA"], "year": [2024], "event_count": [18]}).to_parquet(yearly_path, index=False)
    pd.DataFrame({"event_id": ["a", "b"], "loc_id": ["FRA", "FRA"],
                  "year": [2024, 2024]}).to_parquet(event_path, index=False)
    paths = {"aggregate": yearly_path, "events": event_path}
    monkeypatch.setattr(api, "get_source_parquet_path", lambda spec: paths[spec.source_id])
    monkeypatch.setattr(display, "get_source_parquet_path", lambda spec: paths[spec.source_id])
    metric = {"event_count": api.ApiMetricSpec("event_count", "event_count", "Event count")}
    aggregate = api.ApiSourceSpec("aggregate", "test_pack", "yearly.parquet", "single_source",
                                  "loc_id", "year", "yearly", metric,
                                  {"loc_id", "year"}, {"loc_id", "year", "event_count"})
    events = api.ApiSourceSpec("events", "test_pack", "events.parquet", "single_source_events",
                               "loc_id", "year", "yearly", metric,
                               {"loc_id", "year", "event_id"}, {"loc_id", "year", "event_count"})
    with duckdb.connect() as connection:
        monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: False)
        monkeypatch.setattr(duckdb_helpers, "_get_thread_connection", lambda: connection)
        rows = api.execute_dataset_query(aggregate, select_columns=["loc_id", "year", "event_count"],
                                         exact_filters={"year": 2024})
        assert rows[0]["event_count"] == 18
        displayed = display.query_display_rows(events, event_path, columns=["loc_id", "year", "event_count"],
                                               exact_filters={"year": 2024})
        assert displayed.iloc[0]["event_count"] == 2

@pytest.mark.parametrize("stamp,value,accepted", [
    ("2022-12-01", "2022-12", True), ("2022-12-01", "2023-01", False),
    ("2022-12-01", "2022-12-28", False), ("2024-02-29", "2024-02", True),
    ("2024-02-29", "2024-01", False), ("2024-02-01", "2024-02", True),
])
def test_monthly_bounds_accept_edge_months_without_expanding_exact_dates(monkeypatch, stamp, value, accepted):
    from types import SimpleNamespace
    from mapmover import dataset_query_service as service
    from mapmover.api_query_scope import parse_time_filter
    spec = SimpleNamespace(time_field="timestamp", time_granularity="monthly", source_id="test")
    raw = {"value": value}
    normalized, _, _ = parse_time_filter(spec, raw)
    run = SimpleNamespace(spec=spec, source_time_granularity="monthly", raw_time_filter=raw,
                          normalized_time=normalized, archive_plan=None, _out_of_bounds_error=lambda *args: "outside")
    monkeypatch.setattr(service, "get_api_source_columns", lambda _: {"timestamp"})
    monkeypatch.setattr(service, "get_api_source_time_bounds", lambda _: (stamp, stamp))
    assert (service._DatasetQueryRun.check_time_bounds(run) is None) == accepted


def test_source_time_bounds_preserve_pre_epoch_and_year_columns(source, monkeypatch):
    from dataclasses import replace

    spec, path, _ = source
    assert api.get_api_source_time_bounds(spec) == (2023, 2024)
    # A pooled DuckDB connection can retain the first file's footer and size.
    # Give the second schema its own path, as in an immutable published build.
    path = path.with_name("timestamps.parquet")
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: path)
    with duckdb.connect() as connection:
        connection.execute(
            "COPY (SELECT TIMESTAMPTZ '55500-01-01 (BC) 00:00:00+00' AS timestamp "
            "UNION ALL SELECT TIMESTAMPTZ '1919-05-19 00:00:00+00' "
            "UNION ALL SELECT TIMESTAMPTZ '2026-11-13 00:00:00+00') TO ? (FORMAT PARQUET)",
            [str(path)],
        )
    temporal = replace(spec, time_field="timestamp", time_granularity="timestamp")
    start, end = api.get_api_source_time_bounds(temporal)
    assert start == "0001-01-01T00:00:00"
    assert end == "2026-11-13T00:00:00+00:00"


def test_admin_levels_use_physical_column_across_multiple_geographies(source):
    from mapmover.runtime.source_hints import resolve_geo_contract

    spec, path, metadata = source
    metadata.pop("geographic_level")
    metadata.update(geographic_levels=["0", "1", "2"], geography_family="administrative")
    frame = pd.read_parquet(path)
    frame["admin_level"] = [0, 1, 2]
    frame.to_parquet(path, index=False)
    for index in range(3):
        contract = resolve_geo_contract(f"admin_{index}", metadata)
        result = display.query_display_rows(spec, path, columns=["gdp"],
                                            exact_filters={"geo_level": contract.source_level_value})
        assert result.gdp.tolist() == [index + 1]
    with pytest.raises(ValueError, match="Conflicting"):
        display.query_display_rows(spec, path, columns=["loc_id"],
                                   exact_filters={"geo_level": "country", "admin_level": 1})


def test_country_synonym_for_fixed_admin_zero(source):
    spec, path, _ = source
    assert display.count_display_rows(spec, path, exact_filters={"geo_level": "country"}) == 3


def test_local_display_and_query_policy_is_scoped():
    from types import SimpleNamespace
    from mapmover.resource_policy import current_policy, request_resources
    from mapmover.runtime.result_cap import apply_runtime_result_cap
    from mapmover.dataset_query_service import _DatasetQueryRun
    from mapmover.data_loading import get_catalog_packs

    rows = list(range(7000))
    query = SimpleNamespace(spec=SimpleNamespace(max_limit=500, default_limit=25),
                            payload={"limit": 6000, "offset": 11000},
                            selected_dimensions=[SimpleNamespace(max_groups=100)],
                            spec_error=lambda code, *args, **kwargs: code)
    catalog = {"packs": [{"load_policy": {"can_load_all_sources": False}}]}
    assert _DatasetQueryRun.parse_limit(query) == "result_too_large"
    with request_resources(local=True):
        assert apply_runtime_result_cap(rows) == (rows, None)
        assert len(apply_runtime_result_cap(rows, requested_limit=6000)[0]) == 6000
        assert _DatasetQueryRun.parse_limit(query) is None
        assert (query.limit, query.offset) == (6000, 11000)
        query.payload["limit"] = -1
        assert _DatasetQueryRun.parse_limit(query) == "invalid_limit"
        assert get_catalog_packs(catalog)[0]["load_policy"]["can_load_all_sources"]
        with request_resources(local=False):
            assert len(apply_runtime_result_cap(rows)[0]) == 5000
        assert not current_policy().hosted
    assert current_policy().hosted
    assert not get_catalog_packs(catalog)[0]["load_policy"]["can_load_all_sources"]


def test_bounds_cache_is_published_only_and_tracks_catalog_epoch(source, monkeypatch, tmp_path):
    from mapmover.runtime import published_artifacts as artifacts
    spec, _, _ = source
    calls = []
    def read(path, field):
        calls.append(field)
        return 2000, 2025
    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _: tmp_path/"remote.parquet")
    monkeypatch.setattr(api, "parquet_columns", lambda _: {"year", "end_year", "end_timestamp"})
    monkeypatch.setattr(api.dataset_queries, "source_time_bounds", read)
    monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(artifacts, "get_data_plane_mode", lambda: "local")
    monkeypatch.setenv("S3_BUCKET", "example")
    monkeypatch.setenv("PUBLISHED_ARTIFACT_CACHE_ENABLED", "1")
    monkeypatch.setenv("S3_PREFIX", "published")
    monkeypatch.setenv("S3_PUBLISHED_PREFIX", "published")
    monkeypatch.setattr(api, "control_catalog_cache_epoch", lambda: 1)
    for _ in range(2):
        assert api.get_api_source_time_bounds(spec) == (2000, 2025)
    assert calls == ["year"]
    api.get_api_source_time_bounds(spec, overlap=True)
    assert calls == ["year", "year", "end_year"]
    monkeypatch.setattr(api, "control_catalog_cache_epoch", lambda: 2)
    api.get_api_source_time_bounds(spec)
    api.clear_api_source_spec_cache()
    api.get_api_source_time_bounds(spec)
    assert len(calls) == 5
    monkeypatch.setenv("S3_PREFIX", "wip")
    for _ in range(2):
        api.get_api_source_time_bounds(spec)
    assert len(calls) == 7
