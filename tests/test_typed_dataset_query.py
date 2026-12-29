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


@pytest.mark.parametrize("pack,source", [("world_bank_wdi", "wb_education"), ("un_wpp", "un_wpp")])
def test_decade_samples_use_integer_year_filters(tmp_path, monkeypatch, pack, source):
    path = tmp_path / "annual.parquet"
    countries = ["IRN", "NGA", "ITA", "KOR", "BGD", "BRA"]
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT loc_id, i::INTEGER AS year, i * 2 AS estimate
                    FROM range(1960, 2024) t(i) CROSS JOIN
                    (VALUES ('IRN'), ('NGA'), ('ITA'), ('KOR'), ('BGD'), ('BRA')) c(loc_id))
                    TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id=pack, data_type="metrics", metrics={"estimate": {}},
                    temporal_coverage=dict(field="year", granularity="yearly", start="1960", end="2023"))
    execute = installed_query(monkeypatch, source, metadata, path)
    years = list(range(1960, 2024, 10))
    filters = {"region_ids": countries, "equals": {"year": years}}
    result = execute(filters, metrics=["estimate"], limit=100)
    assert result["row_count"] == 42 and not result["truncated"]
    assert not any(w["code"] == "missing_selected_years" for w in result.get("warnings", []))
    assert {(r["loc_id"], r["year"]) for r in result["rows"]} == {(c, y) for c in countries for y in years}
    assert result["filters_applied"]["time"] == {"start": 1960, "end": 2020}
    subset = execute(dict(filters, time={"start": 1981, "end": 2001}), metrics=["estimate"], limit=100)
    assert {r["year"] for r in subset["rows"]} == {1990, 2000}
    for invalid in ([], [1960, True], ["bad"], [[1960]]):
        assert execute({"equals": {"year": invalid}}, metrics=["estimate"]).status_code == 400
    assert execute({"time": {"years": years}}, metrics=["estimate"]).status_code == 400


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


def test_census_population_and_transfer(tmp_path, monkeypatch):
    from mapmover.runtime import reference_graph, census_comparisons
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [])
    monkeypatch.setattr(census_comparisons, "administrative_events", lambda country: [
        dict(relationship_type="contributed_to", source_loc_id="USA-CO-013", target_loc_id="USA-CO-014", source_name="Boulder County",
             target_name="Broomfield County", date_kind="legal", valid_from="2001-11-15",
             event_id="formation", source_release="https://www.census.gov/")])
    path = tmp_path / "county.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT 'USA-CO-013' AS loc_id, 2000 AS year, 2000 AS geometry_source_year,
                    291288 AS value) TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="usa_census", data_type="metrics",
                    temporal_coverage=dict(field="year", granularity="yearly"),
                    dimensions={"geometry_source_year": {"return_in_rows": True}},
                    metrics={"value": {"value_type": "number", "unit": "people", "years": [2000, 2000]}})
    execute = installed_query(monkeypatch, "usa_census_2000_sf1_county", metadata, path)
    for metric in ("population", "value"):
        result = execute({"time": {"value": 2000}}, metrics=[metric])
        assert isinstance(result, dict), result.body
        assert result["rows"][0][metric] == 291288
        assert result["metric_units"][metric] == "people"
        assert result["metric_availability"][metric]["years"] == [2000, 2000]
        assert any(w.get("to_loc_id") == "USA-CO-014" for w in result["warnings"])
    rows = [{"loc_id": "USA-CO-013", "row_dimensions": {"geometry_source_year": y}} for y in (2000, 2006)]
    check = census_comparisons.comparison_warnings
    source = "usa_census_acs1_county_summary"
    assert check(source, rows, {})[0]["code"] == "boundary_change"
    assert not check(source, rows[1:], {"start": 2006, "end": 2019})
    assert check(source, rows[1:], {"start": 2000, "end": 2006})[0]["code"] == "boundary_comparison_context"
    assert check(source, [], {"start": 2019, "end": 2021})[0]["code"] == "acs1_standard_release_missing"
    assert not check(source.replace("acs1", "acs5"), [], {"value": 2020})


def test_census_summary_explains_only_documented_nulls(tmp_path, monkeypatch):
    from mapmover.runtime import reference_graph, census_comparisons
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [])
    monkeypatch.setattr(census_comparisons, "administrative_events", lambda country: [])
    path = tmp_path / "summary.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT 'USA-TX-301' AS loc_id, 'median_household_income' AS metric,
                     'B19013' AS table_id, * FROM (VALUES
                     (2021, NULL, '-666666666', '-222222222'), (2022, NULL, '-666666666', '-222222222'),
                     (2023, 51087, NULL, NULL), (2024, 51250, NULL, NULL))
                     AS v(year, median_household_income, estimate_sentinel_code, moe_sentinel_code))
                     TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="usa_census", data_type="metrics", temporal_coverage=dict(field="year", granularity="yearly"),
                    dimensions={"table_id": {"return_in_rows": True}},
                    metrics={"median_household_income": {"value_type": "number"}})
    execute = installed_query(monkeypatch, "usa_census_acs5_county_summary", metadata, path)
    def get(start, limit=10):
        return execute({"region_ids":["USA-TX-301"],"time":{"start":start,"end":2024}},
                       metrics=["median_household_income"], limit=limit)
    result = get(2021)
    assert [r["year"] for r in result["rows"]] == [2021, 2022, 2023, 2024]
    assert all(row["median_household_income"] is None and
               row["metric_symbols"]["median_household_income"] == "-666666666"
               for row in result["rows"][:2])
    notes = {w["code"]: w.get("years") for w in result["warnings"]}
    assert notes["estimate_not_computable"] == notes["insufficient_sample_for_margin"] == [2021, 2022]
    assert not any(w["code"] == "estimate_not_computable" for w in get(2023)["warnings"])
    page = get(2021, 1)
    assert next(w["years"] for w in page["warnings"] if w["code"] == "estimate_not_computable") == [2021]


@pytest.mark.parametrize("suffix,official", [("", True), ("_2020", False)])
def test_cejst_rows_disclose_basis(tmp_path, monkeypatch, suffix, official):
    path = tmp_path / "classification.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT 'USA-CO-013-000100' AS loc_id, 2022 AS year,
                           1 AS disadvantaged) TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="cejst", data_type="metrics", temporal_coverage=dict(field="year", granularity="yearly"),
                    metrics={"disadvantaged": {"value_type": "number"}})
    execute = installed_query(monkeypatch, "cejst_classification" + suffix, metadata, path)
    result = execute({"time":{"value":2022}}, metrics=["disadvantaged"])
    assert result["rows"][0]["disadvantaged"] == 1
    assert any(w.get("official") is official for w in result["warnings"])


def test_comparison_context_in_installed_results(tmp_path, monkeypatch):
    path = tmp_path / "example.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT * FROM (VALUES
            ('CAN', 2021, 'ALLAREA', 12), ('CAN', 2024, 'ALLAREA', 14),
            ('USA', 2024, 'URBAN', 15)) t(loc_id, year, dim_location, rate))
            TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="example", geographic_level="admin_0",
                    temporal_coverage=dict(field="year", granularity="yearly"),
                    dimensions={"dim_location":{"return_in_rows":True}},
                    metrics={"rate":{"estimate_projection":{"estimate_through":2023,"first_projected_year":2024}}})
    execute = installed_query(monkeypatch, "series", metadata, path)
    result = execute({"time":{"start":2021,"end":2024}}, metrics=["rate"],
                     sort=[{"field":"rate","direction":"desc"}])
    notes = {n["code"]:n for n in result["warnings"]}
    assert notes["mixed_ranking_dimensions"]["suggested_equals"] == {"dim_location":"ALLAREA"}
    assert notes["observation_year_gaps"]["examples"][0]["loc_id"] == "CAN"
    assert result["rows"][0]["metric_status"]["rate"] == "projection"
    assert result["rows"][-1]["metric_status"]["rate"] == "estimate"
    assert result["metric_availability"]["rate"]["estimate_projection"]["first_projected_year"] == 2024
    assert result["source_time_bounds"]["end"] == 2024


def test_previous_year_per_place_keeps_actual_date_and_never_looks_forward(tmp_path, monkeypatch):
    path = tmp_path / "population.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT * FROM (VALUES
            ('CAN', 2022, 5), ('CAN', 2023, NULL), ('CAN', 2024, 7),
            ('JPN', 2023, 0), ('ITA', 2024, 9)) AS t(loc_id, year, population))
            TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="world_bank_wdi", data_type="metrics", metrics={"population": {}},
                    temporal_coverage=dict(field="year", granularity="yearly", start="2022", end="2024"))
    execute = installed_query(monkeypatch, "annual_population", metadata, path)
    def read(**time):
        return execute({"region_ids": ["CAN", "JPN", "ITA"], "time": time}, metrics=["population"])
    result = read(value=2023)
    assert {(r["loc_id"], r["year"]) for r in result["rows"]} == {("CAN", 2022), ("JPN", 2023)}
    warning, = [w for w in result["warnings"] if w["code"] == "previous_available"]
    assert warning["age"] == 1 and warning["age_unit"] == "year"
    assert [r["loc_id"] for r in read(value=2023, max_age=0)["rows"]] == ["JPN"]
    assert {r["year"] for r in read(value=2025, max_age=1)["rows"]} == {2024}
    for age in (-1, True, 1.5):
        assert read(value=2023, max_age=age).status_code == 400
    assert warning["requested_time"] == "2023" and warning["observed_time"] == "2022"
    assert [r["loc_id"] for r in read(value=2023, fallback="exact")["rows"]] == ["JPN"]
    assert [r["loc_id"] for r in read(start=2023, end=2023)["rows"]] == ["JPN"]
    assert {r["year"] for r in read(value=2025)["rows"]} == {2023, 2024}
    filters = {"region_ids": ["CAN", "JPN"], "equals": {"year": [2022, 2023, 2024]}}
    result = execute(filters, metrics=["population"])
    gaps, = [w for w in result["warnings"] if w["code"] == "missing_selected_years"]
    assert {e["loc_id"]: e["years"] for e in gaps["examples"]} == {"CAN": [2023], "JPN": [2022, 2024]}
    page = execute(filters, metrics=["population"], limit=1)
    assert not any(w["code"] == "missing_selected_years" for w in page.get("warnings", []))


def test_monthly_date_fallback_respects_calendar_and_ranges(tmp_path, monkeypatch):
    path = tmp_path / "climate.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT * FROM (VALUES
            ('CAN', DATE '2023-12-31', 4), ('CAN', DATE '2024-02-29', 6))
            AS t(loc_id, timestamp, temperature)) TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="monthly_climate", data_type="metrics", metrics={"temperature": {}},
                    time_field="timestamp", time_granularity="monthly",
                    temporal_coverage=dict(field="timestamp", granularity="monthly", start="2023-12", end="2024-02"))
    execute = installed_query(monkeypatch, "monthly_climate", metadata, path)
    def read(**time):
        return execute({"region_ids": ["CAN"], "time": time}, metrics=["temperature"])
    result = read(value="2024-01")
    assert result["rows"][0]["temperature"] == 4
    note, = [w for w in result["warnings"] if w["code"] == "previous_available"]
    assert note["observed_time"] == "2023-12" and note["requested_time"] == "2024-01"
    assert read(value="2024-01", fallback="exact")["rows"] == []
    assert read(value="2024-01", max_age=1)["rows"][0]["fallback_age"] == 1
    assert read(value="2024-01", max_age=0)["rows"] == []
    assert read(value="2024-02")["rows"][0]["temperature"] == 6


@pytest.mark.parametrize("bounds", [True, False])
def test_sdg_qualifications_follow_source_columns(tmp_path, monkeypatch, bounds):
    path = tmp_path / "sdg.parquet"
    extra = ", 0 AS source_lower_bound, 10 AS source_upper_bound" if bounds else ""
    with duckdb.connect() as db:
        db.execute(f"""COPY (SELECT 'KEN' AS loc_id, 2023 AS year, 'M' AS dim_nature,
                    'SH_STA_MORT' AS series_code, 5 AS ind_3_1_1 {extra}) TO ? (FORMAT PARQUET)""", [str(path)])
    metadata = dict(pack_id="un_sdg", data_type="metrics", metrics={"ind_3_1_1": {}},
                    dimensions={"dim_nature": {"return_in_rows": True}},
                    temporal_coverage=dict(field="year", granularity="yearly", start="2023", end="2023"))
    execute = installed_query(monkeypatch, "03", metadata, path)
    result = execute({"region_ids": ["KEN"], "time": {"value": 2023}}, metrics=["ind_3_1_1"])
    row, = result["rows"]
    assert row["metric_status"]["ind_3_1_1"] == "Modeled data"
    assert row["row_dimensions"]["series_code"] == "SH_STA_MORT"
    assert any(w["code"] == "incomplete_publisher_bounds" for w in result.get("warnings", [])) != bounds
    if bounds:
        assert row["row_dimensions"]["source_lower_bound"] == 0
        assert row["row_dimensions"]["source_upper_bound"] == 10
