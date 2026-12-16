"""Small installed NWS source, with no dependency on the private archive."""
import asyncio
import json
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from starlette.requests import Request

from mapmover.runtime import nws_archive as archive


COVERAGE = {"start": "2000-01-01", "end": "2026-06-01T12:00:00Z"}
PLACE = "USA-CO-031"
WINDOW = {"start": "2026-06-01T09:30Z", "end": "2026-06-01T10:30Z"}
ID = "202606010900-KBOU-WUUS55-SVRBOU"


@pytest.fixture
def source(tmp_path):
    def write(name, rows):
        path = tmp_path / (name + ".parquet")
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), path)

    def at(hour):
        return datetime(2026, 6, 1, hour, tzinfo=timezone.utc) if hour else None

    states = [("a", "warning", 9, 10), ("b", "warning", 10, 11),
              ("c", None, 9, 11), ("d", "ambiguous", None, None)]
    write("lifecycle", [dict(event_id=k, warning_id=w, in_map=True, product_id=ID,
        identity_status="resolved" if w else "unknown", effective_start=at(start),
        effective_end=at(end), product_issued_at=at(start or 10), status="CAN",
        interval_basis="fixture", wfo="BOU", phenomenon_code="SV", significance_code="W")
        for k, w, start, end in states])
    write("events_with_zones", [dict(event_id=k, event="Storm", geometry_mode="county_refs",
        loc_id=PLACE, timestamp=at(9), raw_text="never include") for k, *_ in states])
    write("spatial/explicit_areas", [dict(event_id=k, loc_id=loc, evidence=e, boundary_year=2026)
        for k, loc, e in [("a", PLACE, "direct_county"), ("b", PLACE, "zone_county"),
                          ("b", "USA-NWSZ-COZ040", "direct_zone"), ("d", PLACE, "direct_county")]])
    write("spatial/county_intersections", [dict(event_id=k, county_loc_id=PLACE,
        boundary_year=2026, boundary_basis="fixed_2026_comparison", small_overlap=True)
        for k in ("a", "c")])
    write("spatial/native_polygons", [dict(event_id="a", bbox_min_lon=0., bbox_max_lon=1.,
        bbox_min_lat=0., bbox_max_lat=1., geometry=shapely.Polygon([(0, 0), (0, 1), (1, 0)]).wkb)])
    write("text_hydration/bulletin_index", [dict(product_id=ID, file="yearly/2026_finished.parquet",
        row_index=0, fetch_status="ok")])
    write("text_hydration/yearly/2026_finished", [dict(product_id=ID, fetch_status="ok", raw_text="abc")])
    return tmp_path


def read(source, metric="alerts", limit=50, offset=0, **kwargs):
    filters = dict(time=WINDOW, region_ids=[PLACE])
    filters.update(kwargs)
    if "point" in filters:
        del filters["region_ids"]
    return archive.execute(source, archive.prepare(metric, filters, COVERAGE), limit, offset)


def test_count_and_revisions(source):
    assert read(source, "event_count") == [dict(event_count=1, matching_states=3, unresolved_states=1)]
    rows = read(source)
    assert len(rows) == 2
    assert rows[1]["event_id"] == "b" and rows[1]["matching_states"] == 2
    assert rows[1]["matched_via"] == ["direct_county", "polygon_small_overlap_fixed_2026", "zone_county"]
    assert "raw_text" not in rows[0]
    assert [r["event_id"] for r in read(source, "revisions", limit=1, offset=1)] == ["c", "b"]
    assert len(read(source, "revisions", equals={"warning_id": "warning"})) == 2


def test_modes_and_exclusive_end(source):
    assert [r["event_id"] for r in read(source, "revisions", time={"value": "2026-06-01T04:00-06:00"})] == ["c", "b"]
    assert [r["event_id"] for r in read(source, time_mode="issued")] == ["b", "d"]
    assert [r["event_id"] for r in read(source, time_mode="started")] == ["b"]
    assert not read(source, time={"value": "2026-06-01T11:00Z"})
    assert archive.prepare("alerts", {"time": {"value": 2026}}, COVERAGE)["clipped"]


def test_spatial_evidence(source):
    assert len(read(source, spatial_mode="targeted", region_ids=["USA-CO"])) == 1
    both = read(source, region_ids=["USA-CO", PLACE])
    assert len(both) == 2 and both[1]["matching_states"] == 2
    assert both[1]["matched_region_ids"] == ["USA-CO", PLACE]
    assert read(source, region_ids=["USA-NWSZ-COZ040"])[0]["matched_via"] == ["direct_zone"]
    assert len(read(source, spatial_mode="overlap")) == 2
    assert read(source, point={"lon": .1, "lat": .1})[0]["matched_via"] == ["native_point"]
    assert not read(source, point={"lon": .9, "lat": .9})


def test_retroactive_and_post_expiry_products(source):
    path = source / "lifecycle.parquet"
    states = pq.read_table(path).to_pylist()
    states[0]["product_issued_at"] = states[0]["effective_end"]
    states[2]["product_issued_at"] = states[0]["effective_end"]
    pq.write_table(pa.Table.from_pylist(states), path)
    assert not read(source, time={"value": "2026-06-01T09:59Z"})
    row = read(source, time_mode="issued", equals={"event_id": "a"})[0]
    assert row["effective_start"] is None
    row = read(source, equals={"event_id": "c"})[0]
    assert row["effective_start"] == row["product_issued_at"] > row["validity_start"]


@pytest.mark.parametrize("filters", [
    {}, {"time": {"value": 1999}}, {"time": WINDOW, "region_ids": []},
    {"time": WINDOW, "equals": {"raw_text": "abc"}}, {"time": WINDOW, "point": None},
    {"time": WINDOW, "region_ids": [PLACE], "point": {"lat": 0, "lon": 0}},
    {"time": WINDOW, "spatial_mode": "overlap", "region_ids": ["USA-NWSZ-COZ040"]},
])
def test_reject_ambiguous_or_invalid(filters):
    with pytest.raises(ValueError):
        archive.prepare("alerts", filters, COVERAGE)


def test_hosted_search_uses_catalog_siblings_and_enriched_lifecycle(source, monkeypatch):
    from types import SimpleNamespace

    from mapmover import api_query_runtime as api, duckdb_helpers
    from mapmover.runtime import published_artifacts

    expected = read(source, region_ids=["USA-CO", PLACE])
    point = read(source, point={"lat": .1, "lon": .1})
    lifecycle = source / "lifecycle.parquet"
    states = pq.read_table(lifecycle)
    events = pq.read_table(source / "events_with_zones.parquet")
    for column in ("event", "loc_id", "geometry_mode"):
        states = states.append_column(column, events[column])
    pq.write_table(states, lifecycle)
    assert read(source, region_ids=["USA-CO", PLACE]) == expected

    root = source / "absent-hosted-root"
    accessed = set()

    def resolve(path, *, data_root, lane, max_bytes):
        assert lane == "active" and max_bytes == 0
        relative = path.relative_to(root).as_posix()
        accessed.add(relative)
        return str(source / relative)

    monkeypatch.setattr(api, "get_source_path", lambda sid: root)
    monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(archive, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(duckdb_helpers, "_configure_httpfs", lambda db: None)
    monkeypatch.setattr(published_artifacts, "resolve_data_artifact_uri", resolve)
    spec = SimpleNamespace(source_id=archive.SOURCE, parquet_name="events_with_zones.parquet",
                           local_parquet_path=source / "events_with_zones.parquet")
    assert api.get_source_parquet_path(spec) == root / spec.parquet_name
    assert read(root, region_ids=["USA-CO", PLACE]) == expected
    assert read(root, point={"lat": .1, "lon": .1}) == point
    assert accessed == {"lifecycle.parquet", "spatial/explicit_areas.parquet",
                        "spatial/county_intersections.parquet", "spatial/native_polygons.parquet"}


def test_free_facade_retains_bulletin_limit(monkeypatch):
    from mapmover.routes import mcp
    monkeypatch.setattr(mcp, "_free_pack_ids", lambda: {"nws_alerts"})
    monkeypatch.setattr(mcp, "_pack_material_effective_access",
                        lambda *_: {"allow": True, "publication_cleared": True})
    args = dict(pack_id="nws_alerts", metrics=["bulletin_text"], filters=dict(equals=dict(product_id=ID)))
    assert mcp._free_facade_gate(None, "get_data", args) is None
    assert "limit" not in args
    args["metrics"] = ["alerts"]
    assert mcp._free_facade_gate(None, "get_data", args) is None
    assert args["limit"] == mcp.free_facade_data_row_limit()


def test_service_local_only(source, monkeypatch):
    from mapmover import api_query_runtime as api, dataset_query_service as service

    meta = dict(source_id=archive.SOURCE, pack_id="nws_alerts", release_state="draft",
                archive_query_version=1, data_type="events", runtime_primary_file="events_with_zones.parquet",
                metrics={k: {} for k in archive.MODES}, temporal_coverage=dict(COVERAGE, field="timestamp", granularity="timestamp"))
    path = source / meta["runtime_primary_file"]
    spec = api._build_dynamic_source_spec(archive.SOURCE, catalog_source=meta,
        metadata_override=meta, parquet_path_override=path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda spec: path)
    monkeypatch.setattr(service, "get_api_source_spec", lambda sid: spec)
    monkeypatch.setattr(service, "load_source_metadata", lambda sid: meta)
    monkeypatch.setattr(service, "_source_material_record", lambda sid: meta)

    def call(metrics, filters, local=True, **extra):
        host = "127.0.0.1" if local else "192.0.2.7"
        req = Request(dict(type="http", method="POST", path="/api/v1/query/dataset",
            headers=[(b"host", host.encode())], client=(host, 123), server=(host, 80), scheme="http", query_string=b""))
        payload = dict(request_id="test-nws-local", pack_id="nws_alerts", source_id=archive.SOURCE,
                       metrics=metrics, filters=filters, **extra)
        response = asyncio.run(service.execute_query_dataset_payload(req, payload))
        return response.status_code, json.loads(response.body)

    filters = dict(time=WINDOW, region_ids=[PLACE])
    status, data = call(["alerts"], filters, limit=1)
    assert status == 200 and data["next_offset"] == 1
    assert "raw_text" not in data["rows"][0]
    detail = dict(equals=dict(product_id=data["rows"][0]["product_id"]), bulletin_offset=1)
    status, data = call(["bulletin_text"], detail)
    assert status == 200 and data["rows"][0]["raw_text"] == "bc"
    assert data["text_limits"]["products"] == 5
    assert call(["bulletin_text"], detail, local=False)[0] in (403, 503)
    assert call(["bulletin_text", "alerts"], filters)[0] == 400
    assert call(["bulletin_text"], filters)[0] == 400
    assert call(["bulletin_text"], detail, limit=500)[0] == 400
