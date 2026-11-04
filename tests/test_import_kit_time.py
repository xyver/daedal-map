"""Import kit time contract, Python side.

The same cases run under node in tests/import_kit_time.test.mjs, so the
browser and the stored rows agree on every period, year, and label.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from import_kit import time as kit_time

CASES = json.loads((Path(__file__).resolve().parents[1] / "import_kit" / "time_cases.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("case", CASES["cases"], ids=lambda c: f"{c['precision']}:{c['value']}")
def test_case(case):
    ms, precision = kit_time.parse(case["value"], case["precision"])
    assert (ms, precision) == (case["epoch_ms"], case["precision"])
    assert kit_time.period_year(ms, precision) == case["period_year"]
    assert kit_time.format(ms, precision) == case["label"]
    assert kit_time.period_start(ms, precision) == ms
    assert kit_time.epoch_us(ms) == ms * 1000


@pytest.mark.parametrize("case", CASES["errors"], ids=lambda c: f"{c['precision']}:{c['value']}")
def test_rejected(case):
    with pytest.raises(ValueError):
        kit_time.parse(case["value"], case["precision"])


def test_no_year_zero_and_bce_order():
    assert kit_time.to_astronomical(-1) == 0
    assert kit_time.to_historical(0) == -1
    with pytest.raises(ValueError):
        kit_time.to_astronomical(0)
    one_bce, _ = kit_time.parse(-1, "year")
    one_ce, _ = kit_time.parse(1, "year")
    assert one_ce - one_bce == 366 * kit_time.MS_PER_DAY  # astronomical year 0 is a leap year


def test_period_start_floors_instants():
    ms, _ = kit_time.parse("2020-04-15T13:45:30Z", "instant")
    assert kit_time.format(kit_time.period_start(ms, "month"), "month") == "Apr 2020"
    week_start = kit_time.period_start(ms, "week")
    assert kit_time.format(week_start, "day") == "Apr 13, 2020"  # the Monday


@pytest.mark.parametrize("value, year", [
    (2020, 2020), (2020.0, 2020), ("2020", 2020), (" 2020 ", 2020), ("2020.0", 2020),
    ("-5000", -5000), ("-500", -500), ("12345", 12345), ("50", 50),
    ("2020-04", 2020), ("2020-04-15", 2020), ("2020-04-15T13:45:30Z", 2020), ("2020-W14", 2020),
    ("-499-01-01", -499),
    (0, None), ("0", None), (2020.5, None), (None, None), (True, None), ("", None),
    ("April 2020", None), ("20200415", None), ("202004", None),
])
def test_year_of(value, year):
    assert kit_time.year_of(value) == year


def test_year_of_dates():
    import datetime as dt

    assert kit_time.year_of(dt.date(1999, 12, 31)) == 1999
    assert kit_time.year_of(dt.datetime(2001, 1, 1, tzinfo=dt.timezone.utc)) == 2001


def test_epoch_ms_of():
    import datetime as dt

    import numpy as np

    assert kit_time.epoch_ms_of(dt.datetime(1965, 4, 1)) == -149990400000
    assert kit_time.epoch_ms_of(dt.datetime(2020, 4, 15, 15, 45, 30, tzinfo=dt.timezone(dt.timedelta(hours=2)))) \
        == kit_time.parse("2020-04-15T13:45:30Z", "instant")[0]
    assert kit_time.epoch_ms_of(dt.date(1500, 1, 1)) == kit_time.parse("1500-01-01", "day")[0]
    assert kit_time.epoch_ms_of(np.datetime64("1965-04-01T00:00:00")) == -149990400000
    assert kit_time.epoch_ms_of(np.datetime64("NaT")) is None
    assert kit_time.epoch_ms_of("1965-04") == -149990400000
    assert kit_time.epoch_ms_of(1586958330000) == 1586958330000
    assert kit_time.epoch_ms_of(1586958330) == 1586958330  # never treated as seconds
    assert kit_time.epoch_ms_of("April") is None


def test_year_range_ms():
    start, end = kit_time.year_range_ms(2020)
    assert (start, end + 1) == (kit_time.parse(2020, "year")[0], kit_time.parse(2021, "year")[0])
    start, end = kit_time.year_range_ms(-1)
    assert end + 1 == kit_time.parse(1, "year")[0]  # 1 BCE is followed by 1 CE


def test_label_never_finer_than_precision():
    ms, _ = kit_time.parse("2020-04", "month")
    assert kit_time.format(ms, "month") == "Apr 2020"
    assert kit_time.format(ms, "year") == "2020"
