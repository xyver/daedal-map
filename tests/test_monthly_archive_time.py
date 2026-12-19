from types import SimpleNamespace

import pytest

from mapmover.api_query_scope import parse_time_filter


MONTHLY = SimpleNamespace(time_field="timestamp", time_granularity="monthly")


def test_archive_calendar_month():
    normalized, exact, where = parse_time_filter(MONTHLY, {"value": "2020-02"})
    assert not exact
    assert normalized == {"start": "2020-02-01T00:00:00", "end": "2020-02-29T23:59:59.999999"}
    assert where == [("timestamp", ">=", normalized["start"]), ("timestamp", "<=", normalized["end"])]
    assert parse_time_filter(MONTHLY, {"start": "2020-02", "end": "2020-02"})[0] == normalized


def test_archive_calendar_month_validation():
    for value in ["2020-00", "2020-13", "2020-2", "0000-01"]:
        with pytest.raises(ValueError):
            parse_time_filter(MONTHLY, {"value": value})
    with pytest.raises(ValueError, match="start_after_end"):
        parse_time_filter(MONTHLY, {"start": "2020-03", "end": "2020-02"})
    daily = SimpleNamespace(time_field="timestamp", time_granularity="daily")
    with pytest.raises(ValueError):
        parse_time_filter(daily, {"value": "2020-02"})
    assert parse_time_filter(MONTHLY, {"value": "2020-02-01"})[1] == {"timestamp": "2020-02-01"}
    assert parse_time_filter(MONTHLY, {"value": 2020})[0]["end"].startswith("2020-12-31")


@pytest.mark.parametrize("stats", [True, False])
def test_monthly_bounds_match_scan_and_fall_back_without_stats(tmp_path, monkeypatch, stats):
    from datetime import datetime
    from unittest.mock import Mock

    import pyarrow as pa
    import pyarrow.parquet as pq
    from mapmover.queries import datasets

    path = tmp_path / "monthly.parquet"
    values = [datetime(2022, 12, 1), datetime(1999, 3, 1), datetime(1979, 1, 1), None]
    pq.write_table(pa.table({"timestamp": values}), path, row_group_size=2, write_statistics=stats)
    scan = Mock(wraps=datasets.source_time_bounds)
    monkeypatch.setattr(datasets, "source_time_bounds", scan)
    assert datasets.monthly_timestamp_bounds(path) == (values[2], values[0])
    assert scan.call_count == (0 if stats else 1)


def test_display_epoch_ms_and_iso_week_filter_use_same_keys():
    import pandas as pd
    from mapmover.execution.item_processing import _temporal_years_for_filter, _build_temporal_key_series
    from mapmover.source_time_contract import resolve_temporal_axis

    frame = pd.DataFrame({"timestamp": [-1, 0, 31536000000]})
    assert _build_temporal_key_series(frame, "timestamp", "daily").tolist() == [-1, 0, 31536000000]
    assert _temporal_years_for_filter(frame, "timestamp", "daily").tolist() == [1969, 1970, 1971]
    week = pd.DataFrame({"timestamp": pd.to_datetime(["2019-12-30", None], utc=True)})
    result = _temporal_years_for_filter(week, "timestamp", "weekly")
    assert result[0] == 2020 and pd.isna(result[1])
    for unit in ["hour", "minute", "second", "instant", "6h"]:
        assert resolve_temporal_axis({"temporal_coverage": {"granularity": unit}}, ["timestamp"])[2]


def test_mapping_preserves_subsecond_bounds_and_whole_end_days():
    from mapmover.execution.load_strategies import _timestamp_pushdown_bounds as bounds
    assert bounds({}, 2020, None, None)[1] == "2020-12-31T23:59:59.999999Z"
    for end in ("2020-02", "2020-02-29"):
        assert bounds({"date_end": end}, None, None, None)[1] == "2020-02-29T23:59:59.999999Z"
    assert bounds({"date_start": "2020-01-01T01:00:00.123456+01:00"}, None, None, None)[0] == "2020-01-01T00:00:00.123456Z"
