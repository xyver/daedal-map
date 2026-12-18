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
