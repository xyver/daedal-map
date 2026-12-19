"""Offline hosted get_data regression using the installed-source reader and real SQL."""
import asyncio
from unittest.mock import AsyncMock

import pytest
import duckdb
from starlette.requests import Request

from mapmover import dataset_query_service as service
from mapmover.api_query_runtime import build_installed_source_spec, get_api_source_columns
from mapmover.runtime.metric_expansion import expand_wildcard_metrics, supports_numeric_map


def test_cached_annual_dates_keep_installed_precision(tmp_path):
    from mapmover.api_query_runtime import resolve_effective_time_spec

    path = tmp_path / "cached.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT 'ABW' AS loc_id, 2024 AS year,
                    DATE '2024-01-01' AS timestamp, 17.2 AS share)
                    TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = {"pack_id": "annual_test", "time_field": "year", "time_granularity": "yearly",
                "metrics": {"share": {"value_type": "number"}}}
    for extra, field in [
        ({"temporal_precision": {"timestamp_coverage": {"complete_from_year": 2020}}}, "timestamp"),
        ({"time_precision": "year"}, "year"),
    ]:
        spec = build_installed_source_spec("annual_test", catalog_source={}, metadata={**metadata, **extra},
                                           parquet_path=path)
        assert resolve_effective_time_spec(spec, {"value": "2024"}).time_field == field


@pytest.fixture
def query(tmp_path, monkeypatch):
    path = tmp_path / "all_countries.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT * FROM (VALUES
            ('CAN', 2, 'Land use', 'Environment', '6.5%', 6.5),
            ('CAN', 1, 'Land use', 'Geography', '6.5%', 6.5),
            (NULL, 3, 'Location', 'Unbound', 'Île <nord>', NULL)
        ) AS t(loc_id, ordinal, field, note, value, area)) TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = {
        "pack_id": "test_profiles", "data_type": "metrics", "row_key": ["ordinal"],
        "temporal_coverage": {"kind": "static"},
        "metrics": {"value": {"value_type": "string", "role": "narrative"},
                    "area": {"value_type": "number"}, "note": {"value_type": "string"}},
        "dimensions": {"ordinal": {"return_in_rows": True}, "field": {"value_type": "string"},
                       "note": {"filterable": False, "return_in_rows": True}},
        "profile_fields": [{"field": "Land use"}, {"field": "Location"}],
    }
    spec = build_installed_source_spec("profiles", catalog_source=metadata, metadata=metadata, parquet_path=path)
    monkeypatch.setattr(service, "load_source_metadata", lambda _: metadata)

    def execute(filters, metrics=None, **kwargs):
        req = Request(dict(type="http", method="POST", path="/mcp", headers=[],
                           client=("127.0.0.1", 1234), query_string=b""))
        payload = dict(pack_id=spec.pack_id, source_id=spec.source_id, metrics=metrics or ["value"],
                       filters=filters, **kwargs)
        run = service._DatasetQueryRun(req, payload)
        run.spec = spec
        run.resolve_source = run.check_source_access = lambda: None
        run.authorize_access = AsyncMock(return_value=None)
        run.available_columns = get_api_source_columns(spec)
        run.log_event = lambda **kw: None
        run.finish = lambda data, *args: data
        return asyncio.run(run.execute())

    return execute


def test_paged_profiles_keep_context(query, monkeypatch):
    filters = {"equals": {"field": "Land use"}}
    first = query(filters, limit=1)
    second = query(filters, limit=1, offset=first["next_offset"])
    assert first["rows"][0]["row_dimensions"] == {"ordinal": 1, "note": "Geography"}
    assert second["rows"][0]["row_dimensions"] == {"ordinal": 2, "note": "Environment"}
    assert not second["truncated"] and second["next_offset"] is None
    monkeypatch.setenv("MCP_TOOL_TEXT_INLINE_MAX_BYTES", "1")
    assert query(filters, limit=2)["next_offset"] == 1
    row = query({"equals": {"ordinal": 3}}, ["value", "note", "area"])["rows"][0]
    assert row["loc_id"] is None and row["value"] == "Île <nord>" and row["area"] is None
    assert row["note"] == "Unbound" and "note" not in row["row_dimensions"]


def test_invalid_text_operations(query):
    assert b"invalid_profile_field" in query({"equals": {"field": "Unknown"}}).body
    assert b"field_not_filterable" in query({"equals": {"note": "Geography"}}).body
    assert b"field_not_filterable" in query({"compare": [{"field": "value", "op": ">", "value": 2}]}).body
    assert query({"compare": [{"field": "area", "op": ">", "value": 2}]}, ["value", "area"])["row_count"] == 2


def test_numeric_layer_selection():
    metrics = {"name": {"value_type": "string"}, "area": {}, "code": {"role": "identifier"}}
    assert not supports_numeric_map(metrics["name"])
    items = expand_wildcard_metrics(
        [{"source_id": "profiles", "metric": "*"}], load_catalog_func=dict, resolve_pack_source_func=None,
        load_source_metadata_func=lambda _: {"metrics": metrics}, metadata_metric_year_range_func=lambda *_: (None, None),
    )
    assert [item["metric"] for item in items] == ["area"]
