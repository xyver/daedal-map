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


def test_label_never_finer_than_precision():
    ms, _ = kit_time.parse("2020-04", "month")
    assert kit_time.format(ms, "month") == "Apr 2020"
    assert kit_time.format(ms, "year") == "2020"
