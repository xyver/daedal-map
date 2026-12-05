"""Explore display collection and MCP dataset queries share one executor."""

import pandas as pd
import pytest
import asyncio
import json
from unittest import mock
from starlette.requests import Request

from mapmover import api_query_runtime
from mapmover.runtime import order_executor_runtime
from mapmover.routes import api_query

from mapmover.api_query_runtime import (
    api_source_ready,
    execute_dataset_query,
    get_api_source_spec,
    get_explore_source_spec,
    get_source_parquet_path,
)
from mapmover.execution.dataset_query_display import query_display_rows, count_display_rows
from mapmover.runtime.order_executor_runtime import load_source_data
from mapmover.data_loading import load_catalog


@pytest.fixture
def factbook():
    spec = get_api_source_spec("world_factbook")
    if spec is None or not api_source_ready(spec):
        pytest.skip("Factbook data is not installed")
    return spec


def test_factbook_display_rows_match_mcp_dataset_query(factbook):
    path = get_source_parquet_path(factbook)
    expected = pd.DataFrame.from_records(execute_dataset_query(
        factbook,
        select_columns=["loc_id", "year", "population"],
        exact_filters={"year": 2020},
        hierarchical_prefix_filters={"loc_id": ["ZAF"]},
    ), columns=["loc_id", "year", "population"])
    actual = query_display_rows(
        factbook, path,
        columns=["loc_id", "year", "population"],
        exact_filters={"year": 2020, "geo_level": "admin_0"},
        starts_with_filters={"loc_id": "ZAF"},
    )
    pd.testing.assert_frame_equal(actual, expected)


def test_factbook_order_loader_uses_mcp_query_with_country_level(factbook):
    frame, _metadata = load_source_data(
        "world_factbook", year=2020,
        exact_filters={"geo_level": "admin_0"},
        columns=["loc_id", "year", "population"],
    )
    assert not frame.empty
    assert set(frame["year"]) == {2020}
    assert "population" in frame.columns


def test_display_count_uses_same_filtered_query(factbook):
    path = get_source_parquet_path(factbook)
    rows = query_display_rows(
        factbook, path, columns=["loc_id", "year"],
        exact_filters={"year": 2020},
        starts_with_filters={"loc_id": "ZAF"},
    )
    count = count_display_rows(
        factbook, path, exact_filters={"year": 2020},
        starts_with_filters={"loc_id": "ZAF"},
    )
    assert count == len(rows)


@pytest.mark.parametrize(
    "source_id",
    [source["source_id"] for source in load_catalog()["sources"] if source.get("pack_id")],
)
def test_catalog_source_display_loads_through_dataset_query(source_id):
    spec = get_explore_source_spec(source_id)
    assert spec is not None, source_id
    if not get_source_parquet_path(spec).exists():
        pytest.skip(f"{source_id} data is not installed")
    frame, metadata = load_source_data(source_id, requested_limit=2)
    assert len(frame) <= 2
    assert metadata.get("source_id") == source_id


def test_explore_only_installed_source_uses_shared_query_without_api_admission(tmp_path):
    source_id = "installed_explore_only"
    source = {
        "source_id": source_id,
        "pack_id": "installed_pack",
        "catalog_surfaces": ["explore", "downloadable"],
        "runtime_primary_file": "yearly.parquet",
        "location_field": "loc_id",
        "temporal_coverage": {"field": "year", "granularity": "yearly"},
        "metrics": {"value": {"name": "Value"}},
        "default_limit": 2,
        "max_limit": 2,
    }
    path = tmp_path / "yearly.parquet"
    pd.DataFrame({
        "loc_id": ["ZAF", "KEN", "NGA", "EGY"],
        "year": [2020, 2020, 2020, 2020],
        "value": [1, 2, 3, 4],
    }).to_parquet(path)

    with (
        mock.patch.object(api_query_runtime, "load_catalog", return_value={"sources": [source]}),
        mock.patch.object(api_query_runtime, "load_source_metadata", return_value=source),
        mock.patch.object(api_query_runtime, "get_source_path", return_value=tmp_path),
        mock.patch.object(order_executor_runtime, "load_source_metadata", return_value=source),
        mock.patch.object(order_executor_runtime, "_get_source_path", return_value=tmp_path),
    ):
        assert get_api_source_spec(source_id) is None
        request = Request({
            "type": "http", "method": "POST", "path": "/api/v1/query/dataset",
            "headers": [], "client": ("test", 0), "server": ("test", 0),
            "scheme": "http", "query_string": b"",
        })
        with (
            mock.patch.object(api_query, "resolve_pack_source_for_query", return_value={"resolution": "unknown_pack_sources"}),
            mock.patch.object(api_query, "log_api_query_event"),
        ):
            denied = asyncio.run(api_query.execute_query_dataset_payload(
                request, {"source_id": source_id, "metrics": ["value"]},
            ))
        assert denied.status_code == 404
        assert json.loads(denied.body)["error"]["code"] == "unknown_source"
        spec = api_query_runtime.get_explore_source_spec(source_id)
        assert spec is not None
        assert api_query_runtime.execute_dataset_query(
            spec, select_columns=["loc_id", "year", "value"],
            exact_filters={"year": 2020}, limit=3,
        )
        frame, _metadata = load_source_data(
            source_id, year=2020,
            columns=["loc_id", "year", "value"], requested_limit=3,
        )
        assert len(frame) == 3  # Map cap, independent of MCP max_limit=2.

    with mock.patch.object(api_query_runtime, "load_catalog", return_value={"sources": []}):
        assert api_query_runtime.get_explore_source_spec(source_id) is None


def test_api_source_ceiling_is_separate_from_map_render_limit(tmp_path):
    source_id = "both_surface_limit_fixture"
    source = {
        "source_id": source_id, "pack_id": "both_surface_pack",
        "catalog_surfaces": ["api", "explore"],
        "runtime_primary_file": "data.parquet", "location_field": "loc_id",
        "metrics": {"value": {"name": "Value"}},
        "default_limit": 2, "max_limit": 2,
    }
    pd.DataFrame({"loc_id": ["EGY", "KEN", "NGA", "ZAF"], "value": [1, 2, 3, 4]}).to_parquet(
        tmp_path / "data.parquet",
    )
    request = Request({
        "type": "http", "method": "POST", "path": "/api/v1/query/dataset",
        "headers": [], "client": ("test", 0), "server": ("test", 0),
        "scheme": "http", "query_string": b"",
    })
    with (
        mock.patch.object(api_query_runtime, "load_catalog", return_value={"sources": [source]}),
        mock.patch.object(api_query_runtime, "load_source_metadata", return_value=source),
        mock.patch.object(api_query_runtime, "get_source_path", return_value=tmp_path),
        mock.patch.object(order_executor_runtime, "load_source_metadata", return_value=source),
        mock.patch.object(order_executor_runtime, "_get_source_path", return_value=tmp_path),
        mock.patch.object(api_query, "pack_effective_access", return_value={"allow": True, "access_lane": "free"}),
        mock.patch.object(api_query, "log_api_query_event"),
    ):
        frame, _ = load_source_data(source_id, columns=["loc_id", "value"], requested_limit=3)
        assert len(frame) == 3
        denied = asyncio.run(api_query.execute_query_dataset_payload(
            request, {"source_id": source_id, "metrics": ["value"], "limit": 3},
        ))
        assert denied.status_code == 400
        assert json.loads(denied.body)["error"]["code"] == "result_too_large"


def test_installed_static_metadata_overrides_stale_catalog_time(tmp_path):
    path = tmp_path / "data.parquet"
    pd.DataFrame({"loc_id": ["ZAF"], "value": [7]}).to_parquet(path)
    entry = {
        "source_id": "static_fixture", "pack_id": "static_pack",
        "temporal_coverage": {"field": "year", "granularity": "yearly"},
        "metrics": {"value": {"name": "Value"}},
    }
    metadata = {
        "source_id": "static_fixture", "pack_id": "static_pack",
        "runtime_primary_file": "data.parquet",
        "temporal_coverage": {"kind": "static"},
        "metrics": {"value": {"name": "Value"}},
    }
    spec = api_query_runtime.build_installed_source_spec(
        "static_fixture", catalog_source=entry, metadata=metadata, parquet_path=path,
    )
    assert spec is not None
    assert spec.time_field is None
    assert spec.query_mode == "single_source_static"
    assert get_source_parquet_path(spec) == path
