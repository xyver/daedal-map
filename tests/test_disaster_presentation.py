"""Source-backed storm labels, event anchors and optional place names."""

import pandas as pd

from mapmover import api_query_runtime as api
from mapmover import dataset_query_service as service
from mapmover.runtime import disaster_presentation as presentation
from mapmover.runtime import event_payload_service as detail
from mapmover.runtime import reference_graph


def test_storm_list_keeps_names_ids_and_distinct_match_reasons(monkeypatch):
    run = object.__new__(service._DatasetQueryRun)
    run.spec = api.ApiSourceSpec(
        "hurricanes", "hurricanes", "events.parquet", "single_source_events", "loc_id", "year", "yearly",
        {"event_count": api.ApiMetricSpec("event_count", "event_count", "")}, set(), set(),
    )
    run.metrics = run.metric_columns = ["event_count"]
    run.selected_dimensions = run.sort_items = []
    run.available_columns = {"event_id", "name", "event_anchor_method", "loc_id", "year"}
    monkeypatch.setattr(service, "load_source_metadata", lambda _: {})
    monkeypatch.setattr(run, "_retain_null_event_rows", lambda: True)
    run.plan_select_columns()
    assert {"name", "event_id", "event_anchor_method"} <= set(run.select_columns)
    storms = [
        ("2024279N21265", "MILTON", "USA-FL", "origin"),
        ("2024268N17278", "HELENE", "USA-FL", "origin"),
        ("2024216N20284", "DEBBY", "CUB", "affected_area"),
    ]
    rows, omitted = run.shape_rows([
        dict(event_id=event_id, name=name, loc_id=loc_id, matched_via=reason, event_count=1, year=2024,
             event_anchor_method="first_exact_land_track_position")
        for event_id, name, loc_id, reason in storms
    ])
    calls = []

    def identities(ids):
        calls.append(ids)
        return [{"loc_id": "USA-FL", "name": "Florida"}]

    monkeypatch.setattr(reference_graph, "identities", identities)
    presentation.annotate_disaster_rows(rows)
    payload = {"rows": rows}
    presentation.annotate_hurricane_matches(payload)
    assert omitted == 0
    assert [(r["event_id"], r["name"], r["loc_id"], r["matched_via"]) for r in rows] == storms
    assert calls == [["USA-FL", "CUB"]]
    assert rows[0]["loc_name"] == rows[1]["loc_name"] == "Florida"
    assert "loc_name" not in rows[2]
    assert rows[2]["values_scope"] == "whole_event"
    assert "origin match" in payload["location_basis"]
    assert "affected_area" in payload["location_basis"]
    assert "does not establish where the storm formed" in payload["location_basis"]


def test_exact_storm_and_affected_page_label_separate_places(tmp_path, monkeypatch):
    event_id = "2024216N20284"
    events = tmp_path / "events.parquet"
    pd.DataFrame([dict(event_id=event_id, name="DEBBY", loc_id="CUB",
                       event_anchor_method="first_exact_land_track_position")]).to_parquet(events)
    pd.DataFrame([dict(event_id=event_id, affected_loc_id=loc, impact_type="wind")
                  for loc in ("USA-FL", "USA-GA")]).to_parquet(tmp_path / "event_areas.parquet")
    candidate = {"source_id": "hurricanes", "pack_id": "hurricanes"}
    monkeypatch.setattr(detail, "_get_exact_event_candidates", lambda *a, **kw: [candidate])
    monkeypatch.setattr(detail, "_resolve_exact_event_parquet_for_candidate", lambda _: (events, {}))
    labels = {"CUB": "Cuba", "USA-FL": "Florida"}
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [
        {"loc_id": loc, "name": labels[loc]} for loc in ids
    ])
    result = detail.get_event_payload(event_id, **candidate, include=["affected_places"], limit=1)
    assert result["event"]["name"] == "DEBBY"
    assert result["event"]["loc_name"] == "Cuba"
    assert "first track position" in result["location_basis"]
    assert "landfall" in result["location_basis"]
    assert "origin match" not in result["location_basis"]
    assert result["affected_places"]["next_offset"] == 1
    assert result["affected_places"]["country_summary"][0]["places"] == 2
    filtered = detail.get_event_payload(event_id, **candidate, include=["affected_places"], affected_country="CUB")
    assert filtered["affected_places"]["places"] == []
    assert filtered["affected_places"]["country_summary"] == result["affected_places"]["country_summary"]
    assert result["affected_places"]["places"] == [
        {"affected_loc_id": "USA-FL", "affected_name": "Florida", "impact_type": "wind"},
    ]


def test_unavailable_graph_retains_original_place_ids(monkeypatch):
    def unavailable(ids):
        raise FileNotFoundError("optional geometry is absent")

    monkeypatch.setattr(reference_graph, "identities", unavailable)
    rows = [{"affected_loc_id": "USA-FL"}, {"impact_type": "wind"}]
    presentation.annotate_disaster_rows(rows, affected=True)
    assert rows == [{"affected_loc_id": "USA-FL"}, {"impact_type": "wind"}]
