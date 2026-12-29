"""Cross-country query behavior on edition-bound observations."""
from types import SimpleNamespace

import pytest

from contracts.census_discovery import statcan_metadata
from mapmover import dataset_query_service as service
from mapmover.runtime.observation_coverage import coverage_warnings


def test_partial_missing_and_symbol_do_not_mean_zero(monkeypatch):
    metadata = {"pack_id": "can_census", "geographic_level": "admin_3",
                "description": "Observations for 2020 on 2021 boundaries.",
                "dimensions": {"geometry_source_year": {"return_in_rows": True}}}
    run = object.__new__(service._DatasetQueryRun)
    run.spec = SimpleNamespace(source_id="example", location_field="loc_id", metadata_source_id=None,
                               time_field="year", query_mode="single_source", metrics={"income": SimpleNamespace(column="value")})
    run.selected_dimensions = run.sort_items = run.label_columns = []
    run.metrics, run.metric_columns = ["income"], ["value"]
    run.available_columns = {"loc_id", "year", "value", "value__symbol", "geometry_source_year"}
    monkeypatch.setattr(service, "load_source_metadata", lambda _: metadata)
    run.plan_select_columns()
    assert "value__symbol" in run.select_columns
    rows, omitted = run.shape_rows([
        dict(loc_id="CAN-ON-3529-020", year=2020, value=None, value__symbol="x", geometry_source_year=2021),
        dict(loc_id="CAN-BC-5915-022", year=2020, value=82000, geometry_source_year=2021),
        dict(loc_id="other", year=2020, value=None),
    ])
    assert omitted == 1 and len(rows) == 2
    assert rows[0]["income"] is None and rows[0]["metric_symbols"] == {"income": "x"}
    warnings = coverage_warnings(metadata, rows, ["CAN-ON-3529-020", "CAN-BC", "missing"], complete=True)
    assert warnings[0]["symbols"]["x"] == "suppressed for confidentiality"
    assert warnings[1]["region_ids"] == ["missing"] and warnings[1]["as_of"] == "2021"
    assert not coverage_warnings(metadata, [], ["missing"], complete=False)


def test_time_overlap_and_disjoint(monkeypatch):
    run = object.__new__(service._DatasetQueryRun)
    run.spec = SimpleNamespace(time_field="year")
    run.archive_plan = None
    run.source_time_granularity = "yearly"
    run.normalized_time = {"start": 2016, "end": 2021}
    monkeypatch.setattr(service, "get_api_source_columns", lambda _: {"year"})
    monkeypatch.setattr(service, "get_api_source_time_bounds", lambda _: (2021, 2021))
    run._out_of_bounds_error = lambda *args: "rejected"
    assert run.check_time_bounds() is None
    assert run.partial_coverage["available_start"] == 2021
    run.normalized_time["end"] = 2020
    assert run.check_time_bounds() == "rejected"


def test_edition_units_and_wildfire_scope():
    meta = statcan_metadata({"pack_id": "can_census", "geographic_level": "admin_3",
                            "description": "Observations on 2016 boundaries.",
                            "metrics": {"income": {"unit": "CAD 2020"}, "july_population_estimate": {}}})
    assert meta["metrics"]["income"]["unit"] == "constant 2020 dollars (CAD)"
    assert coverage_warnings(meta, [], [], complete=True)[0]["geometry_source_year"] == 2016
    source = {"source_id": "wildfire_reviewed_20y"}
    assert coverage_warnings(source, [], ["CAN-BC-5935"], complete=True)[0]["max_admin_level"] == 1
    assert not coverage_warnings(source, [], ["USA-WA"], complete=True)
    assert not coverage_warnings({**source, "max_admin_level_by_country": {}}, [], ["CAN-BC"], complete=True)



def test_statcan_discovery_uses_published_metrics():
    from contracts.mcp_discovery import mcp_full_pack_detail
    sources = [{"source_id": "can_census_example", "source_name": "Population and dwelling counts",
                "description": "Observations on 2021 boundaries.", "geographic_level": "admin_3",
                "metrics": {"comparison_population_2016": {"name": "Earlier count"}}},
               {"source_id": "can_census_example_count", "geographic_level": "admin_3",
                "metrics": {"population": {"name": "Population"}}}]
    result = mcp_full_pack_detail({"pack_id": "can_census", "sources": sources}, catalog="data")
    assert result["census_discovery"]["population_sources"] == [
        {"source_id": "can_census_example_count", "geographic_level": "admin_3"}]
    summary = next(s for s in result["sources"] if s["source_id"] == "can_census_example")
    assert summary["geometry_source_year"] == 2021 and "comparison" in summary["source_name"]


def test_quarterly_full_year_partial_year_and_exact_date(monkeypatch):
    run = object.__new__(service._DatasetQueryRun)
    run.spec = SimpleNamespace(time_field="timestamp")
    run.archive_plan = None
    run.source_time_granularity = "quarterly"
    monkeypatch.setattr(service, "get_api_source_columns", lambda _: {"timestamp"})
    monkeypatch.setattr(service, "get_api_source_time_bounds",
                        lambda _: ("1951-07-01T00:00:00+00:00", "2026-10-01T00:00:00+00:00"))
    run._out_of_bounds_error = lambda *args: "rejected"
    for year in ("2026", "1951"):
        run.raw_time_filter = {"value": year}
        run.normalized_time = {"start": year + "-01-01T00:00:00Z", "end": year + "-12-31T23:59:59Z"}
        assert run.check_time_bounds() is None
    assert run.partial_coverage["available_start"].startswith("1951-07-01")
    run.raw_time_filter = run.normalized_time = {"value": "2026-10-02"}
    assert run.check_time_bounds() == "rejected"


def test_only_warn_beyond_resolution_and_restricted_universe():
    data = {"source_id": "wildfire_reviewed_annual"}
    assert not coverage_warnings(data, [{"loc_id": "CAN-G123"}], ["CAN-BC"], complete=True)
    warning, = coverage_warnings(data, [], ["CAN-BC", "CAN-BC-5915"], complete=True)
    assert warning["region_ids"] == ["CAN-BC-5915"]
    warning, = coverage_warnings({"source_id": "can_census_98100254_detail_a1"}, [], [], complete=True)
    assert "on-reserve" in warning["message"]


def test_year_bounds_do_not_fill_gaps(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from mapmover.queries.datasets import annual_region_bounds
    data = tmp_path / "test.parquet"
    pq.write_table(pa.table({"loc_id": ["CAN-BC", "CAN-BC", "CAN-BC-1", "USA"],
                             "year": [2001, 2024, 2025, 2026]}), data)
    assert annual_region_bounds(data, ["CAN-BC"]) == [("CAN-BC", 2001, 2024, 2)]


def test_climate_uses_exact_aliases_before_paging(monkeypatch):
    import asyncio
    run = object.__new__(service._DatasetQueryRun)
    run.normalized_region_ids = ["CAN-BC", "CAN-ON", "CAN-G123", "CAN-AB"]
    run.hierarchical_prefix_filters = {"loc_id": run.normalized_region_ids}
    run.in_filters, run.exact_filters = {}, {}
    monkeypatch.setattr("mapmover.runtime.external_reference_adapters.administrative_loc_id_aliases",
                        lambda ids: {"CAN-BC": "CAN-G111", "CAN-ON": "CAN-G112", "CAN-AB": "CAN-G113"})
    asyncio.run(run.bind_climate_aliases())
    assert run.in_filters == {"loc_id": ["CAN-G111", "CAN-G112", "CAN-G123", "CAN-G113"]}
    assert not run.hierarchical_prefix_filters


def test_reference_array_has_actionable_batch_example():
    from mapmover.routes.mcp import _convert_reference_scope_error as check
    args = dict(iso3="CAN", from_system="admin_boundary")
    error = check(dict(args, value=["Ontario", "Alberta"]))
    assert error["code"] == "invalid_convert_request" and "items=" in error["message"]
    assert check(dict(args, items=[{"value":"Ontario"}, {"value":"Alberta"}])) is None


def test_busy_preparation_returns_retry_after_for_concurrent_requests(monkeypatch):
    import asyncio
    import json

    monkeypatch.setattr(service, "current_policy", lambda: SimpleNamespace(hosted=True))

    import threading
    from mapmover import mcp_execution

    slots = threading.BoundedSemaphore(1)
    slots.acquire()
    monkeypatch.setattr(mcp_execution, "_CAPACITY", slots)
    monkeypatch.setattr(mcp_execution, "_CAPACITY_WAIT_SECONDS", 0)

    async def request():
        run = object.__new__(service._DatasetQueryRun)
        run.request_id = None
        run.req = SimpleNamespace(state=SimpleNamespace())
        response = await run.execute()
        assert response.status_code == 429 and response.headers["Retry-After"] == "2"
        assert json.loads(response.body)["error"]["code"] == "query_capacity_busy"

    async def batch():
        await asyncio.gather(*(request() for _ in range(7)))
        slots.release()
        assert await service.run_mcp_blocking("get_data", lambda: "ready") == "ready"

    asyncio.run(batch())


def test_statcan_directory_routes_without_source_order():
    from mapmover.runtime.statcan import choose_source
    sources = [dict(source_id=f"can_census_{table}_a{level}", geographic_levels=[level],
                    metric_ids=[metric])
               for level in (0, 1, 2) for table, metric in (
                   ("98100022", "median_age"), ("98100015", "population"),
                   ("17100152", "july_population_estimate"), ("17100005", "july_population_estimate"))]
    ontario = {"region_ids": ["CAN-ON"]}
    assert choose_source(sources, ["median_age"], ontario)[0] == "can_census_98100022_a1"
    assert choose_source(sources, ["population"], {})[0] == "can_census_98100015_a0"
    assert choose_source(sources, ["july_population_estimate"], ontario)[0] == "can_census_17100005_a1"
    assert choose_source(sources, ["median_age"], {"region_ids": ["CAN", "CAN-ON"]})[0] is None


def test_statcan_empty_results_and_revisions():
    source = dict(pack_id="can_census", source_id="can_census_98100015_a4", geographic_level="admin_4",
                  geometry_source_year=2021, metrics={"population": {"years": [2021, 2021]}})
    def warning(loc, year):
        result, = coverage_warnings(source, [], [loc], complete=True, metrics=["population"], time={"value": year})
        return result
    da = "CAN-ON-3520-005-5072"
    assert warning(da, 2021)["tool"] == "resolve_deep_point"
    assert warning(da, 2021)["as_of"] == "2021-05-11"
    assert warning(da, 2018)["code"] == "metric_reference_years"
    assert warning("CAN-XX", 2021)["code"] == "unrecognized_canadian_region"
    assert warning("CAN-ON", 2021)["code"] == "geography_level_mismatch"
    for table in ("17100152", "17100005"):
        source.update(source_id=f"can_census_{table}_a1", geographic_level="admin_1")
        notes = coverage_warnings(source, [{"loc_id": "CAN-ON"}], ["CAN-ON"], complete=True)
        assert [w["code"] for w in notes] == ["estimate_series_revision"]


def test_statcan_historical_bounds_and_mixed_reference_years():
    metadata = dict(source_id="can_census_98100017_a1", geographic_level="admin_1",
                    available_years=[1996, 2001, 2006], metrics={"growth": {"years": [1996, 2006]}})
    notes = coverage_warnings(metadata, [{"loc_id": "CAN-NT", "timestamp": "2001-01-01T00:00:00+00:00"}], ["CAN-NT"],
                              complete=True, metrics=["growth"], time={"value": 2001})
    assert [w["code"] for w in notes] == ["territorial_boundary_change"]
    metadata.update(source_id="can_census_98100057_detail_a1", available_years=[2015, 2016, 2020, 2021],
                    metrics={"income": {"years": [2015, 2020]}, "count": {"years": [2016, 2021]}})
    notes = coverage_warnings(metadata, [{"loc_id": "CAN-ON", "year": 2016}], ["CAN-ON"],
                              complete=True, metrics=["count", "income"], time={"value": 2016})
    assert notes[0]["available_years"] == {"income": [2015, 2020]}


def test_statcan_service_keeps_explicit_source_and_routes_province(monkeypatch):
    from mapmover import data_loading
    sources = [dict(source_id=f"can_census_{table}_a{level}", geographic_levels=[level],
                    metric_ids=["july_population_estimate"])
               for table in ("17100152", "17100005") for level in (0, 1)]
    monkeypatch.setattr(data_loading, "load_api_pack_detail", lambda *a, **kw: {"sources": sources})
    monkeypatch.setattr(service, "get_api_source_spec", lambda sid: SimpleNamespace(pack_id="can_census"))
    for source in sources:
        source.pop("geographic_levels")
    for explicit in ("", "can_census_17100152_a1"):
        run = object.__new__(service._DatasetQueryRun)
        run.req = SimpleNamespace(state=SimpleNamespace())
        run.payload = dict(pack_id="can_census", source_id=explicit, metrics=["july_population_estimate"],
                           filters={"time": {"value": 2025}, "region_ids": ["CAN-ON"]})
        assert run.resolve_source() is None
        assert run.source_id == (explicit or "can_census_17100005_a1")


def test_other_pack_selects_declared_geography_and_time(monkeypatch):
    from mapmover import api_query_runtime as api
    directory = {
        "old": {"source_selection": {"region_depths": [1]}, "temporal_coverage": {"end": "2019"}},
        "national": {"source_selection": {"region_depths": [0]}},
        "province": {"source_selection": {"region_depths": [1]}, "metrics": {"amount": {"observation_years": [2021, 2024]}}},
    }
    monkeypatch.setattr(api, "_get_mcp_pack_source_ids", lambda pack: list(directory))
    monkeypatch.setattr(api, "get_api_source_spec", lambda sid: SimpleNamespace(query_mode="single_source", metrics={"amount": object()}))
    monkeypatch.setattr(api, "load_source_metadata", directory.get)
    def choose(year):
        return api.resolve_pack_source_for_query("other", ["amount"], filters={
            "region_ids": ["AUS-NSW"], "time": {"value": year}})
    assert choose(2024)["selected_source_id"] == "province"
    assert choose(2023)["resolution"] == "no_compatible_source"


def test_declared_cap_roundtrips_and_never_transfers_by_number():
    from contracts.observation_semantics import annotate_bounds, period_warnings
    from contracts.mcp_discovery import mcp_pack_metric_search
    rule = {"value": 3501, "lower_bound_inclusive": 3500, "unit": "people"}
    records = {"count": {"top_code": rule, "name": "Count"}, "other": {"name": "Other"}}
    pack = {"pack_id": "other_country", "sources": [{"source_id": "survey", "metrics": records}]}
    line, = mcp_pack_metric_search(pack, query="count")["metrics"]
    assert line["top_code"] == rule
    rows = [{"count": 3501, "other": 3501, "year": 2019}, {"count": 1, "year": 2021}]
    note, = annotate_bounds("survey", rows, records, records)
    assert note["rows_on_page"] == 1 and set(rows[0]["row_annotations"]) == {"count"}
    assert period_warnings(rows, 3, [])[0]["period_years"] == 3
    assert not period_warnings(rows, 2, [])


def test_long_form_annotations_are_measure_specific():
    from contracts.observation_semantics import measure_plan, measure_symbols
    data = {"measure_rows": {"column": "indicator", "fields": {
        "jobs": {"key": "J", "symbol": "flag"}, "pay": {"key": "P", "symbol": "flag"}}}}
    plan = measure_plan("labour", data, ["jobs", "pay"], {"indicator", "flag"})
    assert plan[1] == ["J", "P"]
    row = {"indicator": "J", "flag": "x"}
    assert measure_symbols(plan, row, {"pay": None, "jobs": None}) == {"jobs": "x"}
    assert measure_symbols(plan, row, {"pay": None, "jobs": 0}) == {}
    assert measure_plan("labour", data, ["jobs"], {"indicator"}) is None


def test_complete_exact_region_coverage_preserves_shared_aliases():
    from mapmover.runtime.observation_coverage import exact_region_warning
    args = (["old", "current", "missing", "direct"], [{"loc_id":"stored"}, {"loc_id":"direct"}],
            {"current":"stored", "old":"stored"})
    assert exact_region_warning(*args, complete=True)[0]["region_ids"] == ["missing"]
    assert not exact_region_warning(*args, complete=False)


def test_mixed_ranking_uses_declared_groups():
    from mapmover.runtime.observation_coverage import observation_notes
    metadata = {"metrics":{"rate":{"headline_filter":{"group":"all"}}},
                "dimensions":{"group":{"return_in_rows":True}}}
    rows = [{"row_dimensions":{"group":value}} for value in ("urban", "rural")]
    note, = observation_notes(metadata, rows, ["rate"], ranked=True)
    assert note["suggested_equals"] == {"group":"all"}
    assert not observation_notes(metadata, rows[:1], ["rate"], ranked=True)
    assert not observation_notes(metadata, rows, ["rate"])


def test_per_metric_projection_and_actual_availability():
    from mapmover.runtime.observation_coverage import observation_notes
    from mapmover.runtime.source_response_semantics import collect_metric_availability
    from contracts.mcp_discovery import _compact_metric_line, _metric_match
    records = {"stock":{"estimate_projection":{"estimate_through":2024, "first_projected_year":2025}},
               "flow":{"estimate_projection":{"estimate_through":2023, "first_projected_year":2024},
                       "observed_availability":{"last_non_null_year":2025}}}
    metadata = {"metrics":records}
    rows = [dict(year=2024, stock=0, flow=20),dict(year=2025, stock=None, flow=30)]
    note, = observation_notes(metadata, rows, list(records))
    assert rows[0]["metric_status"] == {"stock":"estimate","flow":"projection"}
    assert rows[1]["metric_status"] == {"flow":"projection"}
    assert note["metrics"] == ["flow"]
    availability = collect_metric_availability("example", ["flow"], load_source_metadata_func=lambda _:metadata)
    compact = _compact_metric_line("flow", records["flow"], "example", [])
    assert availability["flow"]["observed_availability"] == compact["observed_availability"]
    assert availability["flow"]["estimate_projection"] == compact["estimate_projection"]
    assert _metric_match(["child","mortality"], "rate", {"name":"Under-five mortality rate"}) is not None


def test_year_gaps_are_per_place_and_only_on_complete_annual_results():
    from mapmover.runtime.observation_coverage import observation_notes
    rows = [dict(loc_id="A", year=2007, x=0),dict(loc_id="B", year=2010, x=5),dict(loc_id="A", year=2018, x=1)]
    args = ({"metrics":{"x":{}}},rows,["x"])
    assert not observation_notes(*args, annual=True, complete=False)
    assert not observation_notes(*args, annual=False, complete=True)
    note, = observation_notes(*args, annual=True, complete=True)
    assert note["examples"] == [dict(loc_id="A", metric="x", first_missing_year=2008,last_missing_year=2017)]


def test_us_county_history_outside_census(monkeypatch):
    from mapmover.runtime import census_comparisons as c
    from mapmover.dataset_query_service import acs_count_guidance
    event = dict(source_loc_id="USA-CT-001", target_loc_id="USA-CT-110", last_observed=2021,
                 relationship_type="statistical_crosswalk", relationship_subtype="replacement",
                 source_name="County", target_name="Region", date_kind="statistical", valid_from=None,
                 source_release="publisher")
    monkeypatch.setattr(c, "administrative_events", lambda _: [event])
    note, = c.county_warnings("cbp", [{"loc_id":"USA-CT-001","year":2021}], {"start":2021,"end":2023})
    assert note["last_boundary_year"] == 2021
    assert "metric value" not in acs_count_guidance(["housing_units"])
    assert "metric value" in acs_count_guidance(["population"])


def test_publisher_status_preserves_values_and_unknown_codes():
    from mapmover.runtime.observation_coverage import observation_notes
    rows = [dict(value=1.23, row_dimensions={"dim_nature": code}) for code in ("M", "unknown")]
    observation_notes(dict(pack_id="un_sdg", metrics={"value": {}}), rows, ["value"])
    assert rows[0]["metric_status"]["value"] == "Modeled data" and rows[0]["value"] == 1.23
    assert "metric_status" not in rows[1]
    row = dict(value=0)
    observation_notes(dict(metrics={"value": {"wdi_code": "SH.STA.MMRT"}}), [row], ["value"])
    assert row["metric_status"]["value"] == "modeled estimate"


def test_selected_years_clip_and_respect_symbols():
    from mapmover.runtime.observation_coverage import selected_year_notes
    rows = [dict(loc_id="CAN", year=1990, metric_symbols={"n": "x"})]
    note, = selected_year_notes(rows, ["n"], [1980, 1990, 1995], {"start": 1985}, ["CAN", "ITA"])
    assert note["missing_count"] == 3 and note["examples"][0]["years"] == [1995]
