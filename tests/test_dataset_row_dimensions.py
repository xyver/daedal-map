"""Declared source row dimensions survive public dataset query projection."""
from types import SimpleNamespace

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