"""Regression checks for the December event exploration review."""
import os
from types import SimpleNamespace

import pytest

from mapmover.api_query_scope import parse_time_filter


def test_inclusive_utc_days_and_instants():
    spec = SimpleNamespace(time_field="timestamp", time_granularity="timestamp")
    day = "2023-02-06"
    exact = parse_time_filter(spec, {"value": day})
    assert exact == parse_time_filter(spec, {"start": day, "end": day})
    assert exact[2][-1] == ("timestamp", "<=", day+"T23:59:59.999999")
    assert parse_time_filter(spec, {"value": day+"T00:00Z"})[1] == {"timestamp": day+"T00:00:00"}
    assert parse_time_filter(spec, {"year": 2011})[0]["end"].endswith("59.999999")
    window = parse_time_filter(spec, {"start":"2011-01-01T01:00+03:00", "end":"2010-12-31T23:00Z"})
    assert window[0] == {"start":"2010-12-31T22:00:00", "end":"2010-12-31T23:00:00"}
    with pytest.raises(ValueError, match="start_after_end"):
        parse_time_filter(spec, {"start":day+"T01:00-04:00", "end":day+"T02:00Z"})


@pytest.mark.skipif(not os.getenv("DISASTER_RELEASE_QA"), reason="requires assembled release")
def test_release_events(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from mapmover.routes.api_query import router
    from mapmover import dataset_query_service as service
    monkeypatch.setattr(service, "is_local_loopback_request", lambda req: True)
    app = FastAPI()
    app.include_router(router)

    def query(source, metric, filters, direction="desc"):
        response = client.post("/api/v1/query/dataset", json=dict(request_id="event-review",
            source_id=source, metrics=[metric], filters=filters, limit=10,
            sort=[dict(field=metric, direction=direction)]))
        assert response.status_code == 200, response.text[:200]
        rows = response.json()["rows"]
        assert rows
        return rows

    with TestClient(app) as client:
        from mapmover.runtime.event_payload_service import get_event_payload
        storm = get_event_payload("2024279N21265", pack_id="hurricanes", source_id="hurricanes")
        assert storm["event"]["name"] == "MILTON" and "Track start" in storm["time_note"]
        day = "2023-02-06"
        for start, end in [(day,day), (day+"T04:00+03:00",day+"T05:00+03:00"),
                           (day+"T01:00Z",day+"T02:00Z")]:
            event = query("earthquakes_events","magnitude",{"time":dict(start=start,end=end)})[0]
            assert event["event_id"] == "usgs_comcat:us6000jllz" and event["magnitude"] == 7.8
        joplin = query("tornadoes","max_scale",{"time":{"value":"2011-05-22"}})[0]["event_id"]
        assert joplin.endswith("1105221634-01")
        event = get_event_payload(joplin, pack_id="tornadoes", source_id="tornadoes")
        assert event["event_type"] == "tornado" and "Track start" not in event.get("time_note", "")
        for f in [{"year":2011}, {"equals":{"year":2011}}, {"time":{"year":2011}}]:
            assert query("tornadoes","max_scale",f,"asc")[0]["max_scale"] == 0
        assert query("tornadoes","max_scale",{"time":{"start":1980,"end":2025}})[0]["timestamp"]
        assert query("tsunamis_events","max_water_height_m",{"time":{"year":1930}})[0]["time_precision"] == "day"
        filters = {"time":{"year":2024}}
        assert query("hurricanes","max_category",filters)[0]["max_category"] == "Cat5"
        filters["compare"] = [dict(field="max_category",op=">=",value="Cat5")]
        assert all(r["max_category"]=="Cat5" for r in query("hurricanes","max_category",filters))
        assert query("wildfires_events","reported_area_ha",{"time":{"start":2000,"end":2026}})
