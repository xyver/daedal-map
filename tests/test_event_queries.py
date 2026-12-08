"""One complete event selection, independent of its physical partitioning."""

import duckdb
import pandas as pd
import pytest

from mapmover import duckdb_helpers
from mapmover.queries import events


@pytest.fixture
def event_files(tmp_path, monkeypatch):
    # Use real SQL and Parquet metadata without loading runtime extensions or
    # inheriting a developer's cloud configuration.
    with duckdb.connect() as connection:
        monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: False)
        monkeypatch.setattr(duckdb_helpers, "_get_thread_connection", lambda: connection)
        frame = pd.DataFrame({
            "event_id": ["a", "b", "c", "d", "e"],
            "timestamp": pd.to_datetime(["2025-01-01", "2025-01-02", "2025-01-03", "2024-12-31", "2025-01-04"]),
            "year": [2025, 2025, 2025, 2024, 2025],
            "area": [10, 50, 30, 60, 40],
            "kind": ["fire", "fire", "fire", "fire", "other"],
            "loc_id": ["A.1", "A.2", "A.3", "A.4", "B.1"],
        })
        whole = tmp_path / "whole.parquet"
        first, second = tmp_path / "first.parquet", tmp_path / "second.parquet"
        frame.to_parquet(whole, index=False)
        frame.iloc[:2].to_parquet(first, index=False)
        frame.iloc[2:].to_parquet(second, index=False)
        yield whole, first, second


@pytest.mark.parametrize("layout", ["single", "partitioned"])
def test_filters_projection_and_global_order_limit(event_files, layout):
    whole, first, second = event_files
    selection = whole if layout == "single" else (p for p in [first, second])
    result = events.select_filtered_event_rows(
        selection, columns=(col for col in ["event_id", "unknown", "event_id"]),
        year=2025, start="1735689600000", end="2025-01-03",
        min_value_filters={"area": 20}, exact_filters={"kind": "fire"},
        like_filters={"loc_id": "A.%"}, in_filters={"event_id": ["b", "c", "d"]},
        order_by_desc="area", limit=1,
    )
    assert result["event_id"].tolist() == ["b"]
    assert list(result.columns) == ["event_id", "kind", "loc_id", "area", "year", "timestamp"]


def test_partitioning_does_not_change_result(event_files):
    whole, first, second = event_files
    options = dict(columns=["event_id", "area"], order_by_desc="area")
    pd.testing.assert_frame_equal(
        events.select_filtered_event_rows(whole, **options),
        events.select_filtered_event_rows([first, second], **options),
    )


@pytest.mark.parametrize("failure", ["missing", "corrupt"])
@pytest.mark.parametrize("position", [0, 1])
def test_unreadable_selected_partition_fails(event_files, failure, position):
    _, first, _ = event_files
    bad = first.with_name(f"{failure}.parquet")
    if failure == "corrupt":
        bad.write_bytes(b"not parquet")
    paths = [first]
    paths.insert(position, bad)
    with pytest.raises((duckdb.Error, ValueError)):
        events.select_filtered_event_rows(paths, columns=["event_id"])


def test_empty_selection_and_missing_optional_table(event_files):
    whole, _, _ = event_files
    assert events.select_filtered_event_rows([], columns=["event_id"]).empty
    assert events.select_filtered_event_rows(whole.with_name("absent.parquet"), columns=["event_id"]).empty


@pytest.mark.parametrize("message", ["HTTP 403", "HTTP 500", "404 No files found"])
def test_cloud_read_is_one_selection_and_never_swallows_errors(monkeypatch, message):
    calls = []
    monkeypatch.setattr(events, "parquet_columns", lambda _: {"event_id"})
    monkeypatch.setattr(events, "path_to_uri", lambda path: f"s3://bucket/{path.name}")

    def fail_query(sql, params):
        calls.append((sql, params))
        raise RuntimeError(message)

    monkeypatch.setattr(events, "run_df", fail_query)
    with pytest.raises(RuntimeError, match=message):
        events.select_filtered_event_rows(["first.parquet", "second.parquet"], columns=["event_id"])
    assert calls == [('SELECT "event_id" FROM read_parquet(?)', [["s3://bucket/first.parquet", "s3://bucket/second.parquet"]])]



def test_wildfire_reviewed_projection_cannot_shadow_unqualified_native_event():
    from mapmover.runtime.event_catalog_search import _sort_exact_event_candidates

    sources = [
        {"pack_id": "wildfires", "source_id": source, "_normalized_path": f"data/sources/{source}"}
        for source in ("wildfire_reviewed_events", "wildfires_events")
    ]
    for event_id in ("gfa:2023:3", "cnfdb_point_row:3994", "mtbs:HI2088015667520230808"):
        assert [row["source_id"] for row in _sort_exact_event_candidates(sources, event_id)] == [
            "wildfires_events", "wildfire_reviewed_events",
        ]
