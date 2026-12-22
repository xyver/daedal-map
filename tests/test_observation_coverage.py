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
