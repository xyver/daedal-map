"""US Census interpretation safeguards on the query page and across page breaks."""
import pytest

from mapmover.runtime import census_comparisons as census


def test_income_cap_and_tract_labels_without_guessing_other_measures():
    rows = [
        {"loc_id": "USA-NY-061-000900", "row_dimensions": {"table_id": "B19013"},
         "median_household_income": 250001, "median_household_income_moe": None},
        {"loc_id": "USA-NY-061-002101", "row_dimensions": {"table_id": "B01003"}, "population": 250001},
        {"loc_id": "USA-NY-061-020110", "row_dimensions": {"table_id": "B19013"},
         "median_household_income": 250000},
    ]
    notes = census.comparison_warnings("usa_census_acs5_tract_summary", rows, {"start": 2012, "end": 2024})
    assert [r["loc_name"] for r in rows] == ["Census Tract 9", "Census Tract 21.01", "Census Tract 201.10"]
    assert rows[0]["row_annotations"]["median_household_income"]["lower_bound_inclusive"] == 250000
    assert rows[0]["median_household_income"] == 250001
    assert not any("row_annotations" in r for r in rows[1:])
    assert {n["code"] for n in notes} == {"top_coded", "tract_redelineation_review", "one_row_per_table"}
    assert notes[-1]["boundary_materially_changed"] is None


@pytest.mark.parametrize("relation,last,field", [
    ("statistical_crosswalk", 2021, "statistical_crosswalk"),
    ("superseded_by", 2019, "successors"),
])
def test_last_boundary_and_targets_on_empty_pages(monkeypatch, relation, last, field):
    loc = "USA-CT-003"
    events = [dict(source_loc_id=loc, source_name="Former county", last_observed=last,
                   target_loc_id=target, target_name="Area", relationship_type=relation,
                   relationship_subtype="statistical_replacement" if last == 2021 else "split",
                   date_kind="statistical", valid_from=None, source_release="https://www.census.gov/")
              for target in ("USA-CT-110", "USA-CT-140")]
    monkeypatch.setattr(census, "administrative_events", lambda _: events)
    def check(end):
        return census.comparison_warnings("usa_census_acs5_county_summary", [], {"value": end}, [loc])
    assert not check(last)
    notice, = check(2024)
    assert notice["last_boundary_year"] == last
    assert len(notice[field]) == 2
    assert ("successors" in notice) == (relation == "superseded_by")


def test_summary_cap_controls_and_time_notes():
    rows = [{"year": 2023, "row_dimensions": {"table_id": "B25064"}, "median_gross_rent": 3501},
            {"year": 2024, "row_dimensions": {"table_id": "B25077"}, "median_home_value": 2000001},
            {"year": 2024, "row_dimensions": {"table_id": "B01003"}, "population": 3501},
            {"year": 2024, "row_dimensions": {"table_id": "B25064"}, "median_gross_rent": 3500}]
    notes = census.comparison_warnings("usa_census_acs5_county_summary", rows, {"start": 2023, "end": 2024})
    assert rows[0]["row_annotations"]["median_gross_rent"]["lower_bound_inclusive"] == 3500
    assert rows[1]["row_annotations"]["median_home_value"]["display"] == "$2,000,000 or more"
    assert not any("row_annotations" in row for row in rows[2:])
    assert {n["metric"] for n in notes if n["code"] == "top_coded"} == {"median_home_value", "median_gross_rent"}
    assert {"reference_year_dollars", "overlapping_periods"} <= {n["code"] for n in notes}


def test_summary_publisher_nulls_and_page_limit():
    from types import SimpleNamespace
    run = SimpleNamespace(metrics=["population_moe", "median_household_income"], limit=2,
                          spec=SimpleNamespace(source_id="usa_census_acs5_tract_summary"),
                          available_columns={"metric", "estimate_sentinel_code", "moe_sentinel_code"},
                          selected_dimensions=[], exact_filters={}, in_filters={})
    from contracts.observation_semantics import measure_plan
    plan = measure_plan(run.spec.source_id, {}, run.metrics, run.available_columns)
    assert plan[1] == ["median_household_income", "total_population"]
    rows = [dict(metric="total_population", population_moe=None, moe_sentinel_code="-555555555"),
            dict(metric="median_household_income", median_household_income=None, estimate_sentinel_code="-666666666"),
            dict(metric="total_population", population_moe=None, moe_sentinel_code="-222222222")]
    assert {n["code"] for n in census.missing_estimates(run, rows)} == {"controlled_estimate", "estimate_not_computable"}
    assert not census.summary_annotations(dict(rows[0], population_moe=0), run.metrics)


def test_summary_routes_by_geography_and_coverage():
    directory = [dict(source_id=sid, metric_ids=["population"], temporal_coverage={
        "start": "2009", "end": "2025" if "_acs1_" in sid else "2024"}) for sid in census.ACS_SUMMARIES]
    def choose(loc, year):
        return census.summary_route(["population"], {"region_ids": [loc], "time": {"value": year}}, directory)
    assert choose("USA-DE", 2024)[0] == "usa_census_acs5_county_summary"
    assert choose("USA-CA-037", 2025) == ["usa_census_acs1_county_summary"]
    assert choose("USA-NY-061-002902", 2024) == ["usa_census_acs5_tract_summary"]
    assert not choose("USA-DE", 2000)
    notes = census.comparison_warnings("usa_census_acs1_county_summary", [], {"value": 2024}, ["USA-CO-111"])
    assert any(n["code"] == "acs1_county_coverage" for n in notes)
