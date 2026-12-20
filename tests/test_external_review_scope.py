"""Independent scopes for observations, losses, names and annual precipitation."""

import json

import pandas as pd
import pytest

from contracts.mcp_discovery import _compact_metric_line
from mapmover.runtime import event_payload_service as events
from mapmover.runtime import loc_id_resolution as names
from mapmover.runtime.nasa_power import _rainfall_shift_warnings


def test_observations_are_release_bound_and_missing_differs_from_empty(tmp_path, monkeypatch):
    root = tmp_path / "release" / "data"
    event = root / "sources/tsunamis_events/events.parquet"
    source = root / "packs/tsunamis/data/sources/noaa_ncei_hazel/runups.parquet"
    source.parent.mkdir(parents=True)
    candidate = dict(parquet_path=event, pack_id="tsunamis", source_id="tsunamis_events")
    monkeypatch.setattr(events, "_resolve_event_record", lambda key, **kw: (candidate, {"event_id": key}))

    def fetch(key):
        return events.get_event_payload(key, include=["observations"], limit=1)

    missing = fetch("one")
    assert missing["available"]["observations"] is False
    assert missing["observations"]["count"] is None
    assert missing["observations"]["error"]["code"] == "observations_unavailable"
    assert "parquet" not in str(missing["observations"])
    pd.DataFrame([dict(event_id=key, runup_id=i, source_country="Japan", source_location_name="Port",
                       source_lat=40, source_lon=140, source_record_json=json.dumps(
                           {"runupHt": i, "typeMeasurementId": 2, "private": "hidden"}))
                  for key, i in [("one", 3), ("two", 1), ("one", 0)]]).to_parquet(source)
    obs = fetch("one")["observations"]
    assert obs["available"] and obs["count"] == 1 and obs["truncated"]
    assert obs["rows"][0]["water_height_m"] == 0
    assert obs["rows"][0]["measurement_type_id"] == 2
    assert obs["rows"][0]["location"] == "Port" and "hidden" not in str(obs)
    assert fetch("two")["observations"]["rows"][0]["water_height_m"] == 1
    empty = fetch("absent")["observations"]
    assert empty["available"] and empty["count"] == 0


def test_scope_follows_the_damage_field(monkeypatch):
    key = "noaa_reported_damage_million_usd"
    candidate = dict(pack_id="earthquakes", source_id="earthquakes_events")
    monkeypatch.setattr(events, "_resolve_event_record", lambda eid, **kw: (candidate, {"event_id": eid, key: 42}))
    record = events.get_event_payload("example")
    assert record["event"][key] == 42
    note = record["metric_scope"][key]
    assert "damageMillionsDollarsTotal" in note
    assert _compact_metric_line(key, {}, "earthquakes_events", [])["scope_note"] == note
    assert "scope_note" not in _compact_metric_line(key, {}, "other", [])


def test_shift_screen_separates_places_and_requires_complete_windows():
    rows = []
    for place, amounts in {"A": [1000]*5 + [2200]*5, "B": [900]*9 + [5000],
                           "C": [2000]*5 + [800]*5, "D": [600]*5 + [None] + [1600]*4,
                           "E": [10]*5 + [40]*5}.items():
        rows.extend(dict(loc_id=place, time=str(2011+i), precipitation_total_mm={"rain": v})
                    for i, v in enumerate(amounts))
    assert {w["loc_id"]: w["median_annual_mm"] for w in _rainfall_shift_warnings(rows)} == {
        "A": [1000, 2200], "C": [2000, 800]}


@pytest.mark.parametrize("country,query,expected", [
    ("CAN", "Metro Vancouver", ["Greater Vancouver"]), ("IND", "Bombay", ["Mumbai"]),
    ("ARG", "CABA", ["Ciudad Aut\u00f3noma de Buenos Aires"]),
    ("ARG", "Buenos Aires Province", ["Buenos Aires"]),
    ("ARG", "Buenos Aires", ["Buenos Aires", "Ciudad Aut\u00f3noma de Buenos Aires"])])
def test_scoped_aliases_do_not_hide_an_exact_name(monkeypatch, country, query, expected):
    def lookup(iso, name, **kwargs):
        return {"status": "matched", "match": {"name": name, "loc_id": iso+"-"+str(expected.index(name)),
                                                "admin_level": kwargs["levels"][0]}}

    monkeypatch.setattr(names, "spine_candidates", lookup)
    monkeypatch.setattr(names, "coextensive_admin_name_pair", lambda *a: None)
    monkeypatch.setattr("mapmover.runtime.admin_spine_query.layout_available", lambda *a: False)
    result = names.resolve_admin_text_to_loc_id(query, country_hint=country)
    if len(expected) > 1:
        assert not result["deepest_resolved_loc_id"]
        assert {c["name"] for c in result["candidates"]} == set(expected)
    else:
        assert result["deepest_resolved_loc_id"] == country+"-0"


def test_ranked_query_keeps_scan_cap_and_explains_a_reproducible_retry(monkeypatch):
    from mapmover.api_query_scope import query_scope_rejection
    monkeypatch.setenv("QUERY_MAX_REGION_YEARS", "30")
    scope = dict(query_mode="single_source_events", has_region_filter=True, has_time_filter=True,
                 time_span_years=320, user_sort_count=1, limit=6, region_count=1)
    result = query_scope_rejection(scope)
    assert result["code"] == "query_too_broad"
    assert "after sorting" in result["message"]
    assert "30 years" in result["retry_hint"]
    assert query_scope_rejection(dict(scope, time_span_years=15)) is None


def test_country_alias_uses_selected_country(monkeypatch):
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: {
        "global_admin_baseline": [{"country_code": "LKA", "label": "Sri Lanka", "geometry_status": "available"}]})
    assert names.resolve_country_name("Ceylon")["loc_id"] == "LKA"


def test_unit_and_damage_scope_use_the_same_metadata_as_discovery():
    from contracts.metric_scope import add_metric_scopes
    from mapmover.dataset_query_service import EVENT_METRIC_VALUE_SCOPES
    key = "noaa_reported_damage_million_usd"
    assert EVENT_METRIC_VALUE_SCOPES["earthquakes_events"][key] == "earthquake_damage_only"
    payload = {"metric_units": {"local": "current LCU", "other": "constant 2015 US$"}}
    add_metric_scopes(payload, "wb_economy", ["local", "other"])
    assert set(payload["metric_scope"]) == {"local"}
    assert payload["metric_scope"]["local"] == _compact_metric_line(
        "local", {"unit": "current LCU"}, "wb_economy", [])["scope_note"]
