"""Shared disaster checks. Set DATA_ROOT to an assembled release for Parquet parity."""
import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from contracts.disaster_results import DISASTER_PACKS, annotate_disaster_rows, validate_source
from mapmover import api_query_runtime as api, dataset_query_service as service


CASES = {
    "earthquakes": ("earthquakes_events", "reported_deaths"),
    "wildfires": ("wildfires_events", "reported_area_ha"),
    "floods": ("floods", "source_fatalities"),
    "tornadoes": ("tornadoes", "deaths"),
    "tsunamis": ("tsunamis_events", "max_water_height_m"),
    "volcanoes": ("volcanoes_events", "vei_max"),
    "hurricanes": ("hurricanes", "max_wind_kt"),
}


def test_every_pack_has_a_ranking_case():
    assert set(CASES) == DISASTER_PACKS


@pytest.mark.parametrize("pack", CASES)
def test_bounded_rank_preserves_ties_nulls_and_pages(pack, tmp_path, monkeypatch):
    source, metric = CASES[pack]
    path = tmp_path / "events.parquet"
    with duckdb.connect() as con:
        con.execute(f"""COPY (SELECT 'id-' || i AS event_id, 2022 AS year, 'USA' AS loc_id,
                     CASE WHEN i < 12 THEN i // 2 - 1 END AS "{metric}"
                     FROM range(50001) t(i)) TO '{path.as_posix()}' (FORMAT PARQUET)""")
    monkeypatch.setattr(api, "get_source_parquet_path", lambda spec: path)
    monkeypatch.setattr(service, "get_api_analytics_metadata", lambda *args, **kw: None)
    monkeypatch.setattr(service, "_query_metadata", lambda *_: {})
    run = object.__new__(service._DatasetQueryRun)
    run.spec = api.ApiSourceSpec(source, pack, "events.parquet", "single_source_events",
        "loc_id", "year", "yearly", {metric: api.ApiMetricSpec(metric, metric, metric)}, set(), {metric})
    run.req = None
    run.payload = {}
    run.current_access_lane = lambda **kwargs: "free"
    run.spec_error = lambda code, message, status, **kw: service.JSONResponse({"code":code}, status)
    run.normalized_time = {"start":2000, "end":2025}
    run.available_start, run.available_end = 2000, 2025
    run.normalized_region_ids, run.selected_dimensions, run.label_columns = [], [], []
    run.raw_compare_filters = []
    run.compare_filters = [("year", ">=", 2000), ("year", "<=", 2025)]
    run.filters, run.equals_filters, run.exact_filters = {}, {}, {}
    run.in_filters, run.hierarchical_prefix_filters = {}, {}
    run.metrics = run.metric_columns = [metric]
    run.select_columns = ["event_id", metric, "loc_id"]
    run.requested_sort_count = 1
    run.limit = 10
    run.caller_key, run.ip_hash = "qa:rank", None
    run.caller_identity = SimpleNamespace(is_anonymous=False)
    for direction, offset in (("desc", 0), ("asc", 0), ("desc", 10)):
        run.offset = offset
        run.normalized_sort = [{"field":metric,"direction":direction}]
        run.sort_items = [(metric, direction), ("event_id", "asc")]
        assert run.build_scope() is None and run.rank_probe
        rows = asyncio.run(run.run_query())
        with duckdb.connect() as con:
            expected = con.execute(f"""SELECT event_id FROM read_parquet(?)
                ORDER BY "{metric}" {direction} NULLS LAST, event_id LIMIT 11 OFFSET ?""",
                [str(path), offset]).fetchall()
        assert [row["event_id"] for row in rows] == [r[0] for r in expected]
        assert not run.in_filters
    run.limit = 11
    assert run.build_scope().status_code == 400
    # A long, explicitly bounded multi-measure ranking cannot qualify for
    # the small-source or single-measure exception. No footer read is needed.
    run.normalized_time = {"start":1930, "end":2026}
    run.limit = 5
    run.metric_columns = [metric, "second_metric"]
    monkeypatch.setenv("QUERY_MAX_REGION_YEARS", "50")
    monkeypatch.setattr(service, "current_policy", lambda: SimpleNamespace(hosted=True))
    monkeypatch.setattr(run, "check_time_bounds", lambda: pytest.fail("unnecessary time scan"))
    monkeypatch.setattr("mapmover.queries.geometry.parquet_row_count", lambda _: pytest.fail("unnecessary footer"))
    assert run.check_scope_and_time().status_code == 400


@pytest.mark.parametrize("pack", CASES)
def test_scope_and_missing_impact_are_shared(pack):
    warnings = []
    annotate_disaster_rows(pack+"_coverage", [{"coverage_events":1}], warnings,
                           aggregate=True, metrics=["coverage_events"])
    assert "window" in warnings[0]["message"]
    rows = [{"reported_deaths":None}, {"reported_deaths":0}]
    annotate_disaster_rows(CASES[pack][0], rows, warnings, metrics=["reported_deaths"])
    assert warnings[-1]["code"] == "disaster_impact_reporting"
    assert rows == [{"reported_deaths": None, "value_states": {"reported_deaths": "missing"}}, {"reported_deaths": 0}]
    annotate_disaster_rows(pack+"_aggregates", [{"new_loss":0}], warnings, aggregate=True)
    assert any(w["code"] == "unverified_disaster_rollup" for w in warnings)


def test_future_contract(tmp_path, monkeypatch):
    from mapmover.runtime import event_payload_service as detail
    from contracts.mcp_discovery import source_metric_records
    source = "future_events"
    rules = dict(version=1, source_id=source, scopes={},
                 codes={"kind_code": {"label":"kind_label", "values":{"8":"Example"}}},
                 evidence={"peak":{"count":"samples", "message":"Check the peak."}})
    meta = dict(source_id=source, source_role="events", disaster_results=rules,
                metrics={"kind_code":{"unit":"code"}, "peak":{}})
    columns = {"kind_code", "samples", "peak"}
    validate_source(meta, columns)
    with pytest.raises(ValueError, match="source role"):
        validate_source(dict(meta, source_role="new_projection"), columns)
    assert "kind_label" in source_metric_records(meta, meta)["kind_code"]["scope_note"]
    with pytest.raises(ValueError, match="unclassified"):
        validate_source(dict(meta, source_role="aggregate"), columns)
    with pytest.raises(ValueError, match="invalid codebook"):
        validate_source(meta, columns | {"kind_label"})
    with pytest.raises(ValueError, match="supporting"):
        validate_source(meta, columns - {"samples"})
    with pytest.raises(ValueError, match="incompatible"):
        validate_source(dict(meta, source_id="another"), columns)
    path = tmp_path / "events.parquet"
    with duckdb.connect() as db:
        db.execute(f"""COPY (SELECT 'e' AS event_id, 8 AS kind_code, 12 AS peak, 0 AS samples,
                                    NULL::INTEGER AS reported_deaths)
                       TO '{path.as_posix()}' (FORMAT PARQUET)""")
    candidate = dict(pack_id="tsunamis", source_id=source)
    monkeypatch.setattr(detail, "_get_exact_event_candidates", lambda *a, **kw: [candidate])
    monkeypatch.setattr(detail, "_resolve_exact_event_parquet_for_candidate", lambda _: (path, meta))
    result = detail.get_event_payload("e", pack_id="tsunamis", source_id=source)
    assert result["event"]["kind_label"] == "Example"
    assert result["event"]["kind_code"] == 8
    assert any(w["message"] == "Check the peak." for w in result["warnings"])
    assert any(w["code"] == "disaster_impact_reporting" for w in result["warnings"])


def test_source_specific_meanings():
    for source, field, phrase in (("noaa_flood_aggregates","reported_direct_deaths","reporting states"),
                                  ("earthquake_aggregates","origin_max_magnitude","exact origin"),
                                  ("tornado_aggregates","deaths","direct assignments")):
        warnings = []
        annotate_disaster_rows(source, [{field:0}], warnings, aggregate=True)
        assert phrase in warnings[0]["message"]
    for source in ("wildfires_events", "wildfire_reviewed_events"):
        rows = [{"cnfdb_cause_code":c} for c in ("N","RE","H","U","?")]
        warnings = []
        annotate_disaster_rows(source, rows, warnings)
        assert [r.get("cnfdb_cause_label") for r in rows] == [
            "Natural (lightning)", "Reburn (check original cause)", "Human", "Unknown", None]
        assert warnings[0]["code"] == "unmapped_disaster_code"


@pytest.mark.skipif(not os.environ.get("DISASTER_RELEASE_QA"), reason="requires assembled release")
def test_release_rankings_and_aggregate_inventory(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from mapmover.routes.api_query import router
    root = Path(os.environ["DATA_ROOT"])/"data"/"sources"
    monkeypatch.setattr(service, "is_local_loopback_request", lambda req: True)
    app = FastAPI()
    app.include_router(router)
    with TestClient(app) as client, duckdb.connect(config={"threads":2,"memory_limit":"750MB"}) as db:
        for source, metric in CASES.values():
            body = dict(request_id="rank-check", source_id=source, metrics=[metric], limit=10,
                        filters={"time":{"year_start":2000,"year_end":2025}},
                        sort=[{"field":metric,"direction":"desc"}])
            response = client.post("/api/v1/query/dataset", json=body)
            assert response.status_code == 200, source
            window = "year BETWEEN 2000 AND 2025"
            if source in {"volcanoes_events", "hurricanes", "floods"}:
                window = "year <= 2025 AND (year >= 2000 OR end_timestamp >= TIMESTAMPTZ '2000-01-01 00:00:00+00')"
            expected = db.execute(f"""SELECT event_id, "{metric}" FROM read_parquet(?)
                WHERE {window} ORDER BY "{metric}" DESC NULLS LAST, event_id LIMIT 10""",
                [str(root/source/"events.parquet")]).fetchall()
            assert expected and [(r["event_id"],r[metric]) for r in response.json()["rows"]] == expected, source
        for source, metric, year, value, warning in [
            ("tsunamis_events", "max_water_height_m", 1930, 500, "disaster_measurement_without_observations"),
            ("tornado_aggregates", "deaths", 2011, 0, "disaster_aggregate_scope"),
        ]:
            filters = {"time":{"year_start":year,"year_end":year}}
            if source == "tornado_aggregates":
                filters["equals"] = {"loc_id":"USA"}
            response = client.post("/api/v1/query/dataset", json=dict(request_id="scope-check",
                source_id=source, metrics=[metric], limit=10, filters=filters,
                sort=[{"field":metric,"direction":"desc"}]))
            data = response.json()
            assert response.status_code == 200, str(data)[:300]
            assert data["rows"][0][metric] == value, data["rows"][0]
            assert any(w["code"] == warning for w in data["warnings"])
    import pyarrow.parquet as pq
    checked = set()
    for path in root.glob("*/metadata.json"):
        meta = json.loads(path.read_bytes())
        if meta.get("pack_id") in DISASTER_PACKS:
            validate_source(meta, set(pq.ParquetFile(path.parent/meta["runtime_primary_file"]).schema_arrow.names))
            checked.add(meta["pack_id"])
    assert checked == DISASTER_PACKS


def test_declared_measures_without_known_source(tmp_path, monkeypatch):
    from contracts.disaster_results import scope_note
    measures = {"stage": {"order": ["Green", "O'Brien", "Amber"]}, "level": {"missing": -99}}
    rules = dict(version=1, source_id="future", scopes={}, codes={}, evidence={}, measures=measures)
    meta = dict(source_id="future", source_role="events", metrics={}, disaster_results=rules)
    columns = {"stage", "level"}
    validate_source(meta, columns)
    assert "Green < O'Brien < Amber" in scope_note("future", "stage", meta)
    path = tmp_path / "events.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (SELECT * FROM (VALUES ('Green', 0), ('Amber', -99),
                   ('O''Brien', 1), ('Unclassified', 3)) t(stage, level)) TO ? (FORMAT PARQUET)""", [str(path)])
    monkeypatch.setattr(api, "get_source_parquet_path", lambda spec: path)
    spec = api.ApiSourceSpec("future", "unseen", path.name, "single_source_events", "loc_id",
                             None, None, {}, columns, columns, disaster_results=rules)

    def query(field, filters=None):
        return api.execute_dataset_query(spec, select_columns=["stage", "level"],
                                         sort_items=[(field, "asc")], compare_filters=filters)

    assert [r["stage"] for r in query("stage", [("stage", ">=", "O'Brien")])] == ["O'Brien", "Amber"]
    assert [r["level"] for r in query("level", [("level", "<", 1)])] == [0]
    for field in ("stage", "level"):
        ranked = api.execute_dataset_query(spec, select_columns=[field], sort_items=[(field, "desc")],
                                           require_any_non_null_columns=[field])
        assert len(ranked) == 3
        assert ranked[0][field] == ("Amber" if field == "stage" else 3)
    rows = query("level")
    assert [r["level"] for r in rows] == [0, 1, 3, -99]
    annotate_disaster_rows("future", rows, [], metadata=meta)
    assert rows[-1]["level"] is None and rows[-1]["source_level"] == -99
    with pytest.raises(ValueError, match="conflicting"):
        validate_source(meta, columns | {"source_level"})
    for bad in ({"order": ["A", "A"]}, {"order": []}, {"missing": "0"}, {"missing": float("nan")},
                {"order": ["A"], "missing": 0}, {"order": ["A\x00"]}):
        measures["stage"] = bad
        with pytest.raises(ValueError):
            validate_source(meta, columns)


@pytest.mark.parametrize("pack", sorted(CASES))
def test_zero_and_absence_are_distinct_across_packs(pack):
    source, metric = CASES[pack]
    rows = [{metric: 0}, {metric: None}, {}]
    annotate_disaster_rows(source, rows, [], metrics=[metric])
    assert rows[0] == {metric: 0}
    assert [r["value_states"][metric] for r in rows[1:]] == ["missing", "missing"]


def test_unknown_and_missing_never_become_zero():
    rows = [{"max_scale": n} for n in (0, -9, None)]
    annotate_disaster_rows("tornadoes", rows, [], metrics=["max_scale"])
    assert rows == [{"max_scale": 0},
                    {"max_scale": None, "source_max_scale": -9, "value_states": {"max_scale": "unknown"}},
                    {"max_scale": None, "value_states": {"max_scale": "missing"}}]
    row = {"cause_code": 0, "reported_deaths": 0}
    annotate_disaster_rows("tsunamis_events", [row], [])
    assert row["value_states"] == {"cause_code": "unknown"}
    assert row["cause_code"] == row["reported_deaths"] == 0


def test_normalized_source_state_survives_null_conversion():
    from contracts.disaster_results import supporting_columns
    rules = dict(version=1, source_id="future", scopes={}, codes={}, evidence={},
                 value_state_columns={"loss": "loss_status"})
    meta = dict(source_id="future", source_role="events", metrics={"loss": {}}, disaster_results=rules)
    validate_source(meta, {"loss", "loss_status"})
    assert supporting_columns(rules, ["loss"]) == ["loss_status"]
    rows = [{"loss": n, "loss_status": s} for n, s in [(0, "reported"), (None, "unknown"), (None, "missing")]]
    annotate_disaster_rows("future", rows, [], metrics=["loss"], metadata=meta)
    assert rows == [{"loss": 0}, {"loss": None, "value_states": {"loss": "unknown"}},
                    {"loss": None, "value_states": {"loss": "missing"}}]
    with pytest.raises(ValueError, match="inconsistent"):
        annotate_disaster_rows("future", [{"loss": 0, "loss_status": "missing"}], [], metadata=meta)
    with pytest.raises(ValueError, match="state columns"):
        validate_source(meta, {"loss"})
