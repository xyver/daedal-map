"""Declared source row dimensions survive public dataset query projection."""
from types import SimpleNamespace

import pytest

from mapmover import dataset_query_service as service


def _query_run(monkeypatch, metadata):
    spec = SimpleNamespace(
        source_id="01", metadata_source_id=None, location_field="loc_id",
        time_field="year", query_mode="single_source",
        filterable_fields={"loc_id", "year", "dim_quantile", "source_row_id"},
        metrics={"ind_1_3_1": SimpleNamespace(column="ind_1_3_1")},
    )
    run = object.__new__(service._DatasetQueryRun)
    run.spec = spec
    run.selected_dimensions = []
    run.available_columns = {"loc_id", "year", "dim_quantile", "source_row_id", "ind_1_3_1"}
    run.metric_columns = ["ind_1_3_1"]
    run.sort_items = []
    run.metrics = ["ind_1_3_1"]
    run.label_columns = []
    monkeypatch.setattr(service, "load_source_metadata", lambda _source: metadata)
    run.plan_select_columns()
    return run


def test_dimensioned_sdg_rows_keep_quantile_and_source_id(monkeypatch):
    metadata = {"dimensions": {
        "dim_quantile": {"name": "Quantile", "return_in_rows": True},
        "source_row_id": {"name": "Source row", "return_in_rows": True},
    }}
    run = _query_run(monkeypatch, metadata)
    assert {"dim_quantile", "source_row_id"}.issubset(run.select_columns)
    rows, omitted = run.shape_rows([
        {"loc_id": "AGO", "year": 2018, "dim_quantile": "_T", "source_row_id": "230", "ind_1_3_1": 4.0},
        {"loc_id": "AGO", "year": 2018, "dim_quantile": "Q1", "source_row_id": "229", "ind_1_3_1": 5.0},
    ])
    assert omitted == 0
    assert [(row["row_dimensions"]["dim_quantile"], row["ind_1_3_1"]) for row in rows] == [("_T", 4.0), ("Q1", 5.0)]
    assert [row["row_dimensions"]["source_row_id"] for row in rows] == ["230", "229"]


def test_ordinary_source_response_is_unchanged(monkeypatch):
    run = _query_run(monkeypatch, {})
    rows, omitted = run.shape_rows([{"loc_id": "AGO", "year": 2018, "ind_1_3_1": 4.0}])
    assert omitted == 0
    assert rows == [{"loc_id": "AGO", "year": 2018, "ind_1_3_1": 4.0}]


@pytest.mark.parametrize("source_id, scope_field", [
    ("nhc_season_pdf_impacts", "measure_scope"),
    ("nhc_tcr_reported_impacts", "reported_scope"),
])
def test_hurricane_impact_rows_publish_storm_and_observation_identity(monkeypatch, source_id, scope_field):
    run = _query_run(monkeypatch, {"dimensions": {scope_field: {"return_in_rows": True}}})
    run.spec.source_id = source_id
    run.spec.pack_id = "hurricanes"
    run.spec.filterable_fields.add(scope_field)
    run.available_columns.update({"event_id", "source_event_id", "parent_event_id", "name", scope_field})
    run.plan_select_columns()
    assert {"event_id", "source_event_id", "parent_event_id", "name", scope_field} <= set(run.select_columns)
    rows, omitted = run.shape_rows([
        {"event_id": "observation-1", "parent_event_id": "track-1", "source_event_id": "AL012000",
         "name": "Storm One", "loc_id": "BRB", "year": 2000, scope_field: "US", "ind_1_3_1": 7},
        {"event_id": "observation-2", "parent_event_id": "track-1", "source_event_id": "AL012000",
         "name": "Storm One", "loc_id": "BRB", "year": 2000, scope_field: "US", "ind_1_3_1": 5},
    ])
    assert omitted == 0
    assert [row["event_id"] for row in rows] == ["observation-1", "observation-2"]
    assert all(row["ibtracs_event_id"] == "track-1" and row["storm_name"] == "Storm One" for row in rows)
    assert all(row["source_event_id"] == "AL012000" and row["row_dimensions"] == {scope_field: "US"} for row in rows)

    run.selected_dimensions = [SimpleNamespace(dimension_id=scope_field, column=scope_field)]
    run.plan_select_columns()
    assert not {"event_id", "name", "parent_event_id"} & set(run.select_columns)


def test_volcano_name_and_conditional_eez_annotation_are_returned(monkeypatch):
    run = _query_run(monkeypatch, {"row_annotations": {"eez_attribution": "VLIZ", "other": "Source note"}})
    run.spec.source_id = "volcanoes_events"
    run.spec.pack_id = "volcanoes"
    run.spec.query_mode = "single_source_events"
    run.available_columns.update({"event_id", "volcano_name"})
    run.plan_select_columns()
    assert "volcano_name" in run.select_columns
    rows, _ = run.shape_rows([
        {"loc_id": "USA-G1", "year": 1980, "event_id": "a", "volcano_name": "St. Helens",
         "matched_via": "origin", "ind_1_3_1": 5},
        {"loc_id": "MARINE-XOP", "year": 2021, "event_id": "b", "volcano_name": "Hunga Tonga",
         "matched_via": "eez", "ind_1_3_1": 5},
    ])
    assert rows[0]["volcano_name"] == "St. Helens"
    assert rows[0]["row_annotations"] == {"other": "Source note"}
    assert rows[1]["row_annotations"]["eez_attribution"] == "VLIZ"


def test_affected_place_query_labels_whole_event_values(monkeypatch):
    run = _query_run(monkeypatch, {})
    run.spec.source_id = "tsunamis_events"
    run.spec.pack_id = "tsunamis"
    run.spec.query_mode = "single_source_events"
    run.available_columns.add("event_id")
    run.plan_select_columns()
    rows, _ = run.shape_rows([
        {"loc_id": "MARINE-XOP", "event_id": "event-1", "year": 2011,
         "matched_via": "affected_area", "ind_1_3_1": 5},
        {"loc_id": "NZL", "event_id": "event-2", "year": 2011,
         "matched_via": "origin", "ind_1_3_1": 2},
    ])
    assert rows[0]["values_scope"] == "whole_event"
    assert "values_scope" not in rows[1]

    run.spec.source_id = run.spec.pack_id = "tornadoes"
    run.metrics = ["reported_property_damage_usd"]
    run.spec.metrics[run.metrics[0]] = SimpleNamespace(column=run.metrics[0])
    rows, _ = run.shape_rows([
        {"loc_id": "USA-G1", "event_id": "event-3", "year": 2011,
         "matched_via": "affected_area", "reported_property_damage_usd": 2000},
    ])
    assert rows[0]["metric_values_scope"] == {"reported_property_damage_usd": "source_segment"}
    assert "values_scope" not in rows[0]


def test_disaster_aggregate_uses_requested_admin_grain_unless_explicitly_overridden(monkeypatch):
    run = _query_run(monkeypatch, {})
    run.spec.source_id = "earthquake_aggregates"
    run.spec.pack_id = "earthquakes"
    run.available_columns.add("admin_level")
    run.normalized_region_ids = ["JPN", "TON"]
    run.exact_filters = {}
    run.in_filters = {}
    run.compare_filters = []
    run._apply_disaster_admin_grain()
    assert run.exact_filters == {"admin_level": 0}
    run.normalized_region_ids = ["USA-LA"]
    run.exact_filters = {}
    run._apply_disaster_admin_grain()
    assert run.exact_filters == {"admin_level": 1}
    run.exact_filters = {"admin_level": 2}
    run._apply_disaster_admin_grain()
    assert run.exact_filters == {"admin_level": 2}
    run.normalized_region_ids = ["JPN", "USA-LA"]
    run.exact_filters = {}
    run._apply_disaster_admin_grain()
    assert run.exact_filters == {}



def test_matched_region_ids_keep_single_matches_as_lists(monkeypatch):
    import numpy as np

    run = _query_run(monkeypatch, {})
    rows, _ = run.shape_rows([
        {"loc_id": "MARINE-XOI", "event_id": "event", "year": 2021,
         "matched_via": "eez", "matched_region_ids": np.array(["JPN"]), "ind_1_3_1": 5},
    ])
    assert rows[0]["matched_region_ids"] == ["JPN"]



def test_event_rows_with_no_requested_measurements_keep_their_identity(monkeypatch):
    run = _query_run(monkeypatch, {})
    run.spec.source_id = "volcanoes_events"
    run.spec.pack_id = "volcanoes"
    run.spec.query_mode = "single_source_events"
    run.available_columns.update({"event_id", "volcano_name"})
    run.plan_select_columns()
    rows, omitted = run.shape_rows([
        {"loc_id": "ITA-G1", "event_id": "older", "volcano_name": "Vesuvius", "year": 1850,
         "ind_1_3_1": None},
        {"loc_id": "ITA-G1", "event_id": "known", "volcano_name": "Vesuvius", "year": 1913,
         "ind_1_3_1": 0},
    ])
    assert omitted == 0
    assert [(row["event_id"], row["ind_1_3_1"]) for row in rows] == [("older", None), ("known", 0)]


def test_tsunami_country_attribution_keeps_unknown_geometry(monkeypatch):
    from mapmover.runtime import geography_reference

    monkeypatch.setattr(geography_reference, "load_country_name_to_iso3_map",
                        lambda: {"Indonesia": "IDN", "Korea": "KOR"})
    run = _query_run(monkeypatch, {})
    run.spec.source_id = "tsunamis_events"
    run.spec.pack_id = "tsunamis"
    run.spec.query_mode = "single_source_events"
    run.available_columns.update({"event_id", "source_country"})
    run.plan_select_columns()
    rows, omitted = run.shape_rows([
        {"event_id": "5699", "loc_id": None, "source_country": "INDONESIA", "year": 2018,
         "ind_1_3_1": 437, "matched_region_ids": ["IDN"], "matched_via": "source_country"},
        {"event_id": "unresolved", "loc_id": None, "source_country": "KOREA", "year": 1800},
    ])
    assert omitted == 0
    assert rows[0]["loc_id"] is None
    assert rows[0]["source_origin_country_id"] == "IDN"
    assert rows[0]["matched_region_ids"] == ["IDN"]
    assert "source_origin_country_id" not in rows[1]
