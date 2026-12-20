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
