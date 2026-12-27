"""Event-window parity against assembled data and synthetic boundaries."""
import os
from pathlib import Path

import duckdb
import pytest

from mapmover import api_query_runtime as api


def test_signed_catalog_bounds():
    from mapmover.data_loading import get_catalog_packs
    sources = [dict(source_id=str(i), pack_id="example", temporal_coverage=dict(start=y, end=2026))
               for i, y in enumerate([-4360, -55500])]
    for packs in ([], [dict(pack_id="example", temporal_coverage=dict(start="-4360", end="2026"))]):
        assert get_catalog_packs(dict(sources=sources, packs=packs))[0]["temporal_coverage"]["start"] == "-55500"


def test_interval_edges_and_missing_end(tmp_path, monkeypatch):
    path = tmp_path / "events.parquet"
    with duckdb.connect() as db:
        db.execute(f"""COPY (SELECT * FROM (VALUES
            ('before', TIMESTAMP '2021-01-01', TIMESTAMP '2021-12-31'),
            ('left', TIMESTAMP '2021-12-01', TIMESTAMP '2022-01-01'),
            ('right', TIMESTAMP '2022-12-31', TIMESTAMP '2023-01-01'),
            ('spanning', TIMESTAMP '2021-12-01', TIMESTAMP '2024-01-01'),
            ('unknown', TIMESTAMP '2021-12-31', NULL),
            ('point', TIMESTAMP '2022-01-01', NULL),
            ('after', TIMESTAMP '2023-01-01', NULL)
        ) t(event_id, "timestamp", end_timestamp)) TO '{path.as_posix()}' (FORMAT PARQUET)""")
    monkeypatch.setattr(api, "get_source_parquet_path", lambda spec: path)
    spec = api.ApiSourceSpec("example", "floods", "events.parquet", "single_source_events",
                             "loc_id", "timestamp", "timestamp", {}, set(), set())
    rows = api.execute_dataset_query(spec, select_columns=["event_id"],
        compare_filters=[("timestamp", "<=", "2022-12-31T23:59:59.999999"),
                         ("timestamp", "event_end_gte", "2022-01-01T00:00:00")])
    assert {r["event_id"] for r in rows} == {"left", "right", "spanning", "point"}
    assert str(api.get_api_source_time_bounds(spec, overlap=True)[1]).startswith("2024")


@pytest.mark.skipif(not os.getenv("DISASTER_RELEASE_QA"), reason="requires assembled release")
def test_event_search_defaults(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from mapmover.routes.api_query import router
    from mapmover import dataset_query_service as service
    from mapmover.runtime.event_payload_service import get_event_payload
    monkeypatch.setattr(service, "is_local_loopback_request", lambda req: True)
    app = FastAPI()
    app.include_router(router)

    def query(source, metric, filters, sort=None, status=200):
        response = client.post("/api/v1/query/dataset", json=dict(request_id="event-window",
            source_id=source, metrics=[metric], filters=filters, limit=100,
            sort=[dict(field=sort or metric, direction="desc")]))
        assert response.status_code == status, response.text[:240]
        return response.json()

    with TestClient(app) as client:
        path = Path(os.environ["DATA_ROOT"])/"data"/"sources"/"volcanoes_events"/"events.parquet"
        for mode in (None, "start"):
            time = {"year": 2022}
            if mode:
                time["match"] = mode
            result = query("volcanoes_events", "event_count", {"time": time}, "timestamp")
            rows = result["rows"]
            condition = "year=2022" if mode else "year<=2022 AND (year=2022 OR end_year>=2022)"
            expected = duckdb.execute(f"SELECT event_id FROM read_parquet(?) WHERE {condition}", [str(path)]).fetchall()
            assert {r["event_id"] for r in rows} == {r[0] for r in expected}
            assert any("Hunga Tonga" in r["volcano_name"] for r in rows) == (mode is None)
            assert [r["timestamp"] for r in rows] == sorted((r["timestamp"] for r in rows), reverse=True)
        storm = query("hurricanes", "max_wind_kt", {"time":{"start":"2024-10-09","end":"2024-10-10"}})
        assert any(r["name"] == "MILTON" and r["max_wind_source"] for r in storm["rows"])
        assert any(w["code"] == "wind_comparability" for w in storm["warnings"])
        bad = query("earthquakes_events", "magnitude", {"time":{"year":2023},
            "compare":[dict(field="magnitude", op=">=", value="seven")]}, status=400)
        assert bad["error"]["code"] == "invalid_filter_value"
        bad = query("earthquakes_events", "magnitude", {"time":{"value":"2023-02-30"}}, status=400)
        assert "calendar" in bad["error"]["message"]
        fires = query("wildfires_events", "reported_area_ha", {"equals":{"year":[2002, 2024]}})
        assert {r["year"] for r in fires["rows"]} == {2002, 2024}
        fire = get_event_payload("cnfdb_point_row:1266", pack_id="wildfires",
                                 source_id="wildfire_reviewed_events", include=["relationships"])
        assert "DONNIE CREEK" in fire["event"]["reported_fire_name"]
        assert fire["event"]["reported_area_ha"] > 619000 and fire["relationship_note"]
