"""The Explore response exposes one temporal contract to the browser."""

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
