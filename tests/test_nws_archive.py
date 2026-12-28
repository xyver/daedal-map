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


def test_point_adds_direct_county_and_forecast_zone_without_duplicate_states(source, monkeypatch):
    from mapmover.runtime import nws_point_areas

    areas = [
        {"kind": "county", "loc_id": PLACE, "boundary_basis": "dated_edition", "source_year": 2026},
        {"kind": "forecast_zone", "loc_id": "USA-NWSZ-COZ040",
         "boundary_basis": "current_boundary_comparison", "source_year": 2026},
    ]
    monkeypatch.setattr(nws_point_areas, "resolve_point_areas", lambda *_: (areas, []))
    point = {"lon": .1, "lat": .1}
    filters = {"time": WINDOW, "point": point}
    plan = archive.prepare("alerts", filters, COVERAGE)
    result = {"rows": archive.execute(source, plan, 50, 0), "warnings": []}
    archive.annotate(result, plan, filters)
    row, = result["rows"]
    assert row["event_id"] == "b" and row["matching_states"] == 2
    assert row["matched_via"] == ["native_point", "point_county", "point_forecast_zone_current_comparison"]
    assert row["matched_region_ids"] == [PLACE, "USA-NWSZ-COZ040"]
    assert result["point_areas"] == areas
    assert "point_current_boundary_comparison" in {item["code"] for item in result["warnings"]}
    assert read(source, "event_count", point=point) == [
        dict(event_count=1, matching_states=2, unresolved_states=0),
    ]
    revisions = read(source, "revisions", point=point, limit=1, offset=1)
    assert [row["event_id"] for row in revisions] == ["b"]
    assert revisions[0]["matched_via"] == ["point_forecast_zone_current_comparison"]

    def unexpected_lookup(*_):
        pytest.fail("Polygon-only mode resolved a county or zone")

    monkeypatch.setattr(nws_point_areas, "resolve_point_areas", unexpected_lookup)
    row, = read(source, point=point, spatial_mode="overlap")
    assert row["event_id"] == "a" and row["matched_via"] == ["native_point"]


def test_point_area_fallback_is_reported_without_suppressing_native_hits(source, monkeypatch):
    from mapmover.runtime import nws_point_areas

    monkeypatch.setattr(nws_point_areas, "resolve_point_areas", lambda *_: ([], ["forecast_zone", "county"]))
    filters = {"time": WINDOW, "point": {"lon": .1, "lat": .1}}
    plan = archive.prepare("alerts", filters, COVERAGE)
    result = {"rows": archive.execute(source, plan, 50, 0), "warnings": []}
    archive.annotate(result, plan, filters)
    assert result["point_areas"] == []
    assert result["rows"][0]["matched_via"] == ["native_point"]
    warning = next(row for row in result["warnings"] if row["code"] == "point_area_unavailable")
    assert warning["area_types"] == ["forecast_zone", "county"]


def test_point_area_resolves_public_zone_and_dated_county(monkeypatch):
    from mapmover.runtime import family_point_resolution, nws_point_areas
    from mapmover.runtime import selected_family_query, temporal_admin_point_query

    point = {"lat": 39.9503, "lon": -105.2365}
    time = datetime(2021, 12, 30, 18, tzinfo=timezone.utc)
    zone = {"loc_id": "USA-NWSZ-COZ039", "source_year": 2026, "source_edition": "nws_public_zones_2026_04_16"}
    county = {"loc_id": "USA-CO-013", "admin_level": 2, "source_year": 2021,
              "source_edition": {"selection_start": "2021-01-01", "selection_end_exclusive": "2022-01-01"}}

    def resolve_county(country, points, *, as_of):
        assert (country, points, as_of) == ("USA", [point], "2021-12-30")
        return [{"stack": [county]}]

    monkeypatch.setattr(temporal_admin_point_query, "resolve_points", resolve_county)
    monkeypatch.setattr(selected_family_query, "selected_family_point_route", lambda *_: None)
    monkeypatch.setattr(family_point_resolution, "resolve_family_points", lambda *_: [
        {"weather_zone": {"matches": [zone, {"loc_id": "USA-NWSFZ-COZ239"}]}},
    ])
    areas, unavailable = nws_point_areas.resolve_point_areas(point, time, time)
    assert not unavailable
    assert [(row["loc_id"], row["boundary_basis"], row["source_year"]) for row in areas] == [
        ("USA-NWSZ-COZ039", "current_boundary_comparison", 2026),
        ("USA-CO-013", "dated_edition", 2021),
    ]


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

    from mapmover.runtime import nws_point_areas

    zone = {"kind": "forecast_zone", "loc_id": "USA-NWSZ-COZ040",
            "boundary_basis": "current_boundary_comparison", "source_year": 2026}
    monkeypatch.setattr(nws_point_areas, "resolve_point_areas", lambda *_: ([zone], ["county"]))
    point = {"time": WINDOW, "point": {"lat": .9, "lon": .9}}
    status, data = call(["alerts"], point)
    assert status == 200 and data["filters_applied"]["spatial_mode"] == "any"
    assert data["point_areas"] == [zone]
    assert "spatial_mode='overlap'" in data["location_basis"]
    assert data["rows"][0]["matched_via"] == ["point_forecast_zone_current_comparison"]
    status, data = call(["alerts"], {**point, "spatial_mode": "overlap"})
    assert status == 200 and data["row_count"] == 0
