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
