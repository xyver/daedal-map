"""Temporal response contracts for Explore and point results."""

from mapmover.runtime.confirmed_order_response_runtime import build_confirmed_order_response_payload


def test_confirmed_order_delta_keeps_only_canonical_temporal_fields():
    time_range = {"min": 2020, "max": 2021, "available": [2020, 2021], "granularity": "yearly"}
    result = {
        "type": "data",
        "data_type": "metrics",
        "multi_year": True,
        "time_range": time_range,
        "time_data": {"2020": {"USA": {"value": 1}}},
        "metric_time_ranges": {"value": {"min": 2020, "max": 2021}},
    }
    delta = {"2021": {"USA": {"value": 2}}}

    response = build_confirmed_order_response_payload(
        result,
        geojson={"type": "FeatureCollection", "features": []},
        count=0,
        time_data=delta,
    )

    assert response["time_data"] == delta
    assert response["time_range"] == time_range
    assert response["metric_time_ranges"] == result["metric_time_ranges"]
    assert {"year_data", "year_range", "metric_year_ranges"}.isdisjoint(response)


def test_mixed_edition_parent_links_require_whole_shape_containment():
    from shapely.geometry import box
    from mapmover.runtime.temporal_admin_deep_query import _link_returned_parents

    rows = [
        {"loc_id": "new", "admin_level": 4, "source_year": 2023},
        {"loc_id": "inside", "admin_level": 5, "source_year": 2020, "parent_id": "old"},
        {"loc_id": "split", "admin_level": 5, "source_year": 2020, "parent_id": "old"},
    ]
    polygons = {"new": box(0, 0, 1, 1), "inside": box(.1, .1, .2, .2), "split": box(.5, .5, 1.5, 1.5)}
    _link_returned_parents(rows, {"4": 2023, "5": 2020}, polygons, "parent_id")
    assert rows[1]["parent_id"] == "new"
    assert rows[1]["source_parent_loc_id"] == "old"
    assert rows[1]["parent_link_status"] == "selected_parent_contains_shape"
    assert rows[2]["parent_id"] == "old"
    assert rows[2]["parent_link_status"] == "source_parent_not_in_result"


def test_release_window_precision_and_future_hold_are_explicit():
    from mapmover.runtime.detail_temporal_release import select_edition

    release = {"records": {3: [
        {"source_year": 2016, "selection_start": "2016-01-01", "selection_end_exclusive": "2017-09-01"},
        {"source_year": 2017, "selection_start": "2017-09-01", "selection_end_exclusive": None},
    ]}}
    spring = select_edition(release, 3, as_of="2017-06-01")
    assert spring["source_year"] == 2016
    assert spring["selection_end_precision"] == "month"
    fall = select_edition(release, 3, as_of="2017-09-01")
    assert fall["source_year"] == 2017
    assert fall["selection_start_precision"] == "month"
    assert select_edition(release, 3, as_of="2200-01-01")["as_of_after_latest_edition"] is True


def test_county_recode_requires_the_selected_successor_and_preserves_source():
    from mapmover.runtime.temporal_admin_point_query import _link_returned_parents

    for county, expected in [("USA-SD-102", "USA-SD-102"), ("USA-SD-007", "USA-SD-113")]:
        tract = {"loc_id": "USA-SD-113-940800", "admin_level": 3, "source_year": 2010,
                 "parent_id": "USA-SD-113"}
        rows = [{"loc_id": county, "admin_level": 2, "source_year": 2017}, tract]
        _link_returned_parents(rows, {"2": 2017}, {}, "parent_id")
        assert tract["parent_id"] == expected
        assert tract["source_parent_loc_id"] == "USA-SD-113"
        assert tract["parent_link_status"] == (
            "selected_parent_county_recode" if county == expected else "source_parent_not_in_result"
        )
