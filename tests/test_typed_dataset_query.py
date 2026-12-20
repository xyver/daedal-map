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
    return installed_query(monkeypatch, "profiles", metadata, path)


def installed_query(monkeypatch, source_id, metadata, path):
    spec = build_installed_source_spec(source_id, catalog_source=metadata, metadata=metadata, parquet_path=path)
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


@pytest.mark.parametrize("source_id", [
    "usa_census_acs1_county_summary", "usa_census_acs5_county_summary", "usa_census_acs5_tract_summary",
])
def test_census_table_ties_across_pages(tmp_path, monkeypatch, source_id):
    from mapmover.runtime import reference_graph
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [
        {"loc_id": loc, "name": "Lake County"} for loc in ids if loc == "USA-CO-065"])
    path = tmp_path / "summary.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (
            SELECT printf('USA-CO-%03d', 2*i+1) AS loc_id, 2024 AS year, table_id,
                   CASE WHEN table_id='B01003' THEN 100 END AS population,
                   CASE WHEN table_id='B19013' THEN 60000 END AS median_household_income,
                   CASE WHEN table_id='B25077' THEN 300000 END AS median_home_value
            FROM range(64) counties(i)
            CROSS JOIN (VALUES ('B25077'), ('B01003'), ('B19013')) tables(table_id)
        ) TO ? (FORMAT PARQUET)""", [str(path)])
    metrics = ["population", "median_household_income", "median_home_value"]
    metadata = dict(pack_id="usa_census", data_type="metrics",
                    temporal_coverage=dict(field="year", granularity="yearly"),
                    dimensions={"table_id": {"return_in_rows": True}},
                    metrics={key: {"value_type": "number"} for key in metrics})
    execute = installed_query(monkeypatch, source_id, metadata, path)
    for sort in ([], [{"field": "population", "direction": "desc"}]):
        def fetch(offset, limit):
            return execute({"time": {"value": 2024}}, metrics=metrics, sort=sort, offset=offset, limit=limit)
        full = fetch(0, 192)
        assert isinstance(full, dict), full.body
        if "_county" in source_id:
            assert sum(row.get("loc_name") == "Lake County" for row in full["rows"]) == 3
        assert [s["field"] for s in full["sort"]][-3:] == ["loc_id", "year", "table_id"]
        assert len({(r["loc_id"], r["row_dimensions"]["table_id"]) for r in full["rows"]}) == 192
        for size in (50, 100):
            pages = []
            for offset in range(0, 192, size):
                page = fetch(offset, size)
                assert page["next_offset"] == (offset + size if offset + size < 192 else None)
                pages.extend(page["rows"])
            assert pages == full["rows"]


def test_cbp_industry_breaks_county_year_ties(tmp_path, monkeypatch):
    from mapmover.runtime import reference_graph
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [])
    path = tmp_path / "cbp.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT 'USA-CO-065' AS loc_id, 2023 AS year, naics, 12 AS emp
                    FROM (VALUES ('72----'), ('------')) codes(naics)) TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="usa_cbp", temporal_coverage=dict(field="year", granularity="yearly"),
                    dimensions={"naics": {"return_in_rows": True}}, metrics={"emp": {}})
    execute = installed_query(monkeypatch, "cbp", metadata, path)
    pages = [execute({"time": {"value": 2023}}, metrics=["emp"], limit=1, offset=i) for i in (0, 1)]
    assert [p["rows"][0]["row_dimensions"]["naics"] for p in pages] == ["------", "72----"]


def test_wildfire_summary_labels_without_event_ids(tmp_path, monkeypatch):
    from mapmover.runtime import reference_graph, external_reference_adapters
    path = tmp_path / "summary.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT 'USA-G1ABC-G2DEF' AS loc_id, 2024 AS year, 3 AS wildfire_reviewed_20y_count)
                    TO ? (FORMAT PARQUET)""", [str(path)])
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [{"loc_id": ids[0], "name": "Lake County"}])
    monkeypatch.setattr(external_reference_adapters, "display_country_ids", lambda ids: {ids[0]: "USA-CO-065"})
    metric = "wildfire_reviewed_20y_count"
    metadata = dict(pack_id="wildfires", data_type="metrics",
                    temporal_coverage=dict(field="year", granularity="yearly"), metrics={metric: {}})
    execute = installed_query(monkeypatch, "wildfire_reviewed_20y", metadata, path)
    row, = execute({"time": {"value": 2024}}, metrics=[metric])["rows"]
    assert row["loc_id"] == "USA-G1ABC-G2DEF" and row["country_loc_id"] == "USA-CO-065"
    assert row["loc_name"] == "Lake County" and row[metric] == 3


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
