"""Published USA region IDs must resolve disaster rows bound to Global IDs."""

from pathlib import Path
from types import SimpleNamespace

import pandas as pd

from mapmover import api_query_runtime as api
from mapmover import dataset_query_service as query_service
from mapmover.runtime import external_reference_adapters as bridge_api


def test_disaster_state_and_county_filters_use_pinned_global_crosswalk(tmp_path, monkeypatch):
    lookup = tmp_path / "geometry" / "preferred_lookup.parquet"
    lookup.parent.mkdir(parents=True)
    pd.DataFrame([
        ("USA-G-OK", "USA-OK"),
        ("USA-G-OK-031", "USA-OK-031"),
        ("USA-G-FL", "USA-FL"),
        ("USA-G-FL-057", "USA-FL-057"),
    ], columns=["baseline_loc_id", "preferred_loc_id"]).to_parquet(lookup, index=False)
    events = tmp_path / "events.parquet"
    pd.DataFrame([
        ("USA-G-OK-031", 2024, "tornado"),
        ("USA-G-FL-057", 2024, "hurricane"),
    ], columns=["loc_id", "year", "event_id"]).to_parquet(events, index=False)

    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    monkeypatch.setattr(bridge_api, "get_external_adapter", lambda _system: object())
    monkeypatch.setattr(bridge_api, "admitted_bridge", lambda _adapter: SimpleNamespace(
        identity_translation_path="geometry/preferred_lookup.parquet"))
    api._global_aliases_for_preferred_loc_id.cache_clear()
    try:
        for pack, region, expected in [
            ("tornadoes", "USA-OK", "tornado"),
            ("tornadoes", "USA-OK-031", "tornado"),
            ("hurricanes", "USA-FL", "hurricane"),
            ("hurricanes", "USA-FL-057", "hurricane"),
        ]:
            spec = api.ApiSourceSpec(pack, pack, "events.parquet", "single_source_events",
                                     "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"year"})
            rows = api.execute_dataset_query(
                spec, select_columns=["event_id"], exact_filters={"year": 2024},
                hierarchical_prefix_filters={"loc_id": [region]},
            )
            assert rows == [{"event_id": expected}]
    finally:
        api._global_aliases_for_preferred_loc_id.cache_clear()
from mapmover.runtime.api_contract_normalization import normalize_machine_region_ids


def test_published_marine_composite_loc_id_is_accepted():
    loc_id = "MARINE-MRG23621-MRG23628-MRG23635-MRG24086"
    assert normalize_machine_region_ids([loc_id]) == ([loc_id], None)
    assert normalize_machine_region_ids(["MARINE"]) == (["MARINE"], None)
    assert normalize_machine_region_ids(["MARINE-"])[1] is not None


def test_explicit_source_is_allowed_when_bound_to_its_pack(monkeypatch):
    spec = api.ApiSourceSpec(
        "tsunami_aggregates", "tsunamis", "yearly.parquet", "single_source",
        "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"loc_id", "year"},
    )
    monkeypatch.setattr(query_service, "get_api_source_spec", lambda source_id: spec if source_id == spec.source_id else None)
    run = object.__new__(query_service._DatasetQueryRun)
    run.req = SimpleNamespace(state=SimpleNamespace())
    run.payload = {
        "pack_id": "tsunamis",
        "source_id": "tsunami_aggregates",
        "metrics": ["event_count"],
        "filters": {"time": {"value": 2011}},
    }
    run.request_id = None

    assert run.resolve_source() is None
    assert run.source_id == "tsunami_aggregates"
    assert run.pack_id == "tsunamis"


def test_release_envelope_event_sources_discover_packaged_affected_areas(tmp_path, monkeypatch):
    source = tmp_path / "data" / "sources" / "earthquakes_events" / "events.parquet"
    source.parent.mkdir(parents=True)
    pd.DataFrame([("MARINE-XOP", 2011, "quake-1")], columns=["loc_id", "year", "event_id"]).to_parquet(source, index=False)
    areas = tmp_path / "data" / "packs" / "earthquakes" / "data" / "locations" / "event_areas.parquet"
    areas.parent.mkdir(parents=True)
    pd.DataFrame([("quake-1", "JPN")], columns=["event_id", "affected_loc_id"]).to_parquet(areas, index=False)
    monkeypatch.setattr(api, "get_source_path", lambda _source_id: str(source.parent))
    metadata = {
        "pack_id": "earthquakes", "location_field": "loc_id", "time_field": "year",
        "runtime_primary_file": "events.parquet", "data_type": "events",
        "temporal_coverage": {"field": "year", "granularity": "yearly"},
    }
    spec = api._build_dynamic_source_spec(
        "earthquakes_events", catalog_source=metadata, metadata_override=metadata,
        parquet_path_override=source,
    )
    assert spec is not None
    assert spec.affected_area_path == areas
    rows = api.execute_dataset_query(spec, select_columns=["loc_id", "event_id"], exact_filters={"year": 2011}, hierarchical_prefix_filters={"loc_id": ["JPN"]})
    assert rows == [{"loc_id": "MARINE-XOP", "event_id": "quake-1"}]


def test_hurricane_affected_area_filter_keeps_one_row_per_storm(tmp_path, monkeypatch):
    lookup = tmp_path / "geometry" / "preferred_lookup.parquet"
    lookup.parent.mkdir(parents=True)
    pd.DataFrame([
        ("USA-G-FL", "USA-FL"),
        ("USA-G-FL-057", "USA-FL-057"),
    ], columns=["baseline_loc_id", "preferred_loc_id"]).to_parquet(lookup, index=False)
    events = tmp_path / "events.parquet"
    pd.DataFrame([
        ("2024216N20284", "CUB-G-ANCHOR", 2024),
        ("2024268N17278", "USA-G-FL-057", 2024),
    ], columns=["event_id", "loc_id", "year"]).to_parquet(events, index=False)
    areas = tmp_path / "event_areas.parquet"
    pd.DataFrame([
        ("2024216N20284", "USA-G-FL-057"),
        ("2024216N20284", "USA-G-FL"),
        ("2024268N17278", "USA-G-FL-057"),
    ], columns=["event_id", "affected_loc_id"]).to_parquet(areas, index=False)

    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(api, "get_source_parquet_path", lambda _spec: events)
    monkeypatch.setattr(bridge_api, "get_external_adapter", lambda _system: object())
    monkeypatch.setattr(bridge_api, "admitted_bridge", lambda _adapter: SimpleNamespace(
        identity_translation_path="geometry/preferred_lookup.parquet"))
    api._global_aliases_for_preferred_loc_id.cache_clear()
    try:
        spec = api.ApiSourceSpec(
            "hurricanes", "hurricanes", "events.parquet", "single_source_events",
            "loc_id", "year", "yearly", {}, {"loc_id", "year"}, {"year"},
            affected_area_path=areas,
        )
        rows = api.execute_dataset_query(
            spec, select_columns=["event_id"], exact_filters={"year": 2024},
            hierarchical_prefix_filters={"loc_id": ["USA-FL"]},
        )
        assert {row["event_id"] for row in rows} == {"2024216N20284", "2024268N17278"}
        assert len(rows) == 2
        assert api.execute_dataset_query(
            spec, select_columns=[], exact_filters={"year": 2024},
            hierarchical_prefix_filters={"loc_id": ["USA-FL"]}, count_only=True,
        ) == [{"row_count": 2}]
    finally:
        api._global_aliases_for_preferred_loc_id.cache_clear()
