"""One time contract for stored rows, the wire, and labels.

Every temporal row stores ``timestamp`` as UTC microseconds at the start of
its period, with a precision the source declares once: ``year``, ``month``,
``week`` (ISO week, Monday start), ``day``, or ``instant``. Years use
historical numbering with no year 0 (-500 is 500 BCE, and -1 is followed by 1);
date arithmetic uses astronomical years (historical -1 is astronomical 0), the
same proleptic Gregorian calendar DuckDB and JavaScript use. Python's
``datetime`` stops at year 1, so this module does its own day arithmetic and
covers the oldest sources (year -55500).

The JavaScript twin is ``static/modules/shared/time.mjs``; both run the cases
in ``import_kit/time_cases.json``.
"""

from __future__ import annotations

import re

PRECISIONS = ("year", "month", "week", "day", "instant")
MS_PER_DAY = 86_400_000
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


# Calendar arithmetic -------------------------------------------------------

def to_astronomical(year: int) -> int:
    """Historical year to astronomical year; year 0 does not exist."""
    year = int(year)
    if year == 0:
        raise ValueError("year 0 does not exist in historical numbering")
    return year + 1 if year < 0 else year


def to_historical(year: int) -> int:
    """Astronomical year to historical year."""
    year = int(year)
    return year - 1 if year <= 0 else year


def days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 for an astronomical proleptic Gregorian date."""
    year -= month <= 2
    era = year // 400
    year_of_era = year - era * 400
    day_of_year = (153 * (month + (-3 if month > 2 else 9)) + 2) // 5 + day - 1
    day_of_era = year_of_era * 365 + year_of_era // 4 - year_of_era // 100 + day_of_year
    return era * 146097 + day_of_era - 719468


def civil_from_days(days: int) -> tuple[int, int, int]:
    """Astronomical (year, month, day) for days since 1970-01-01."""
    days += 719468
    era = days // 146097
    day_of_era = days - era * 146097
    year_of_era = (day_of_era - day_of_era // 1460 + day_of_era // 36524 - day_of_era // 146096) // 365
    day_of_year = day_of_era - (365 * year_of_era + year_of_era // 4 - year_of_era // 100)
    month_index = (5 * day_of_year + 2) // 153
    day = day_of_year - (153 * month_index + 2) // 5 + 1
    month = month_index + (3 if month_index < 10 else -9)
    return year_of_era + era * 400 + (month <= 2), month, day


def _days_in_month(year: int, month: int) -> int:
    if month == 12:
        return 31
    return days_from_civil(year, month + 1, 1) - days_from_civil(year, month, 1)


def iso_week_start_days(week_year: int, week: int) -> int:
    """Days since the epoch of the Monday starting ISO week ``week`` of an astronomical year."""
    jan4 = days_from_civil(week_year, 1, 4)
    monday_of_week1 = jan4 - ((jan4 + 3) % 7)  # 1970-01-01 was a Thursday
    return monday_of_week1 + (week - 1) * 7


def _iso_weeks_in_year(week_year: int) -> int:
    return (iso_week_start_days(week_year + 1, 1) - iso_week_start_days(week_year, 1)) // 7


def iso_week_of_days(days: int) -> tuple[int, int]:
    """(astronomical ISO week-year, week number) of a day."""
    year = civil_from_days(days)[0]
    for week_year in (year + 1, year, year - 1):
        start = iso_week_start_days(week_year, 1)
        if days >= start:
            return week_year, (days - start) // 7 + 1
    raise AssertionError("unreachable")


# Parsing ---------------------------------------------------------------------

_YEAR = re.compile(r"^\s*([+-]?\d{1,6})\s*$")
_MONTH = re.compile(r"^\s*([+-]?\d{1,6})-(\d{1,2})\s*$")
_WEEK = re.compile(r"^\s*([+-]?\d{1,6})-W(\d{1,2})\s*$", re.I)
_DAY = re.compile(r"^\s*([+-]?\d{1,6})-(\d{1,2})-(\d{1,2})\s*$")
_INSTANT = re.compile(
    r"^\s*([+-]?\d{1,6})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?"
    r"\s*(Z|[+-]\d{2}:?\d{2})?\s*$", re.I)


def parse(value, precision: str) -> tuple[int, str]:
    """Return ``(epoch_ms, precision)`` for the start of the period ``value`` names.

    Years in ``value`` are historical. The precision is declared, never
    inferred from the value: a bare number is a year only when the precision
    is ``year``, and epoch milliseconds only when it is ``instant``.
    """
    if precision not in PRECISIONS:
        raise ValueError(f"unknown precision {precision!r}")
    if isinstance(value, bool):
        raise ValueError("a boolean is not a time")
    if precision == "instant" and isinstance(value, (int, float)):
        return int(value), precision
    if precision == "year" and isinstance(value, int):
        return days_from_civil(to_astronomical(value), 1, 1) * MS_PER_DAY, precision
    text = str(value)
    if precision == "year":
        match = _YEAR.match(text)
        if not match:
            raise ValueError(f"not a year: {value!r}")
        return days_from_civil(to_astronomical(int(match[1])), 1, 1) * MS_PER_DAY, precision
    if precision == "month":
        match = _MONTH.match(text) or _DAY.match(text)
        if not match:
            raise ValueError(f"not a month: {value!r}")
        year, month = to_astronomical(int(match[1])), int(match[2])
        _check_month(month, value)
        return days_from_civil(year, month, 1) * MS_PER_DAY, precision
    if precision == "week":
        match = _WEEK.match(text)
        if not match:
            raise ValueError(f"not an ISO week: {value!r}")
        year, week = to_astronomical(int(match[1])), int(match[2])
        if not 1 <= week <= _iso_weeks_in_year(year):
            raise ValueError(f"week {week} does not exist in {match[1]}")
        return iso_week_start_days(year, week) * MS_PER_DAY, precision
    if precision == "day":
        match = _DAY.match(text)
        if not match:
            raise ValueError(f"not a day: {value!r}")
        year, month, day = to_astronomical(int(match[1])), int(match[2]), int(match[3])
        _check_month(month, value)
        if not 1 <= day <= _days_in_month(year, month):
            raise ValueError(f"day {day} does not exist: {value!r}")
        return days_from_civil(year, month, day) * MS_PER_DAY, precision
    match = _INSTANT.match(text)
    if not match:
        raise ValueError(f"not an ISO 8601 instant: {value!r}")
    year, month, day = to_astronomical(int(match[1])), int(match[2]), int(match[3])
    _check_month(month, value)
    ms = (days_from_civil(year, month, day) * MS_PER_DAY
          + (int(match[4]) * 3600 + int(match[5]) * 60 + int(match[6] or 0)) * 1000
          + int((match[7] or "0").ljust(6, "0")) // 1000)
    zone = (match[8] or "Z").upper()
    if zone != "Z":
        sign = 1 if zone[0] == "+" else -1
        digits = zone[1:].replace(":", "")
        ms -= sign * (int(digits[:2]) * 60 + int(digits[2:])) * 60_000
    return ms, precision


def _check_month(month: int, value) -> None:
    if not 1 <= month <= 12:
        raise ValueError(f"month {month} does not exist: {value!r}")


_PLAIN_YEAR = re.compile(r"^\s*([+-]?\d{1,5})(?:\.0+)?\s*$")
_LEADING_DATE_YEAR = re.compile(r"^\s*([+-]?\d{1,5})-(?:W?\d)")


def year_of(value) -> int | None:
    """The historical year a loose value names, or None.

    For request fields and filters, where a year may arrive as an int, a
    whole float, a numeric string, a date, or an ISO date string. The whole
    signed year is kept (``-5000`` is 5000 BCE, never ``-500``); year 0, a
    fractional number, or anything else returns None rather than a guess.
    """
    import datetime as _dt

    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (_dt.date, _dt.datetime)):
        return value.year
    if isinstance(value, int):
        return value or None
    if isinstance(value, float):
        return int(value) or None if value.is_integer() else None
    text = str(value)
    match = _PLAIN_YEAR.match(text) or _LEADING_DATE_YEAR.match(text)
    if not match:
        return None
    return int(match[1]) or None


def epoch_ms_of(value) -> int | None:
    """UTC epoch milliseconds of a date-like value, or None.

    Accepts a ``datetime`` (aware values are converted to UTC, naive ones are
    taken as UTC), a ``date``, a ``numpy.datetime64``, an ISO 8601 instant,
    day, or month string, or a number, which is taken as epoch milliseconds
    (the wire form) and never reinterpreted by its size. Works for any year,
    including years before 1970 and before year 1.
    """
    import datetime as _dt

    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, _dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(_dt.timezone.utc)
        return (days_from_civil(value.year, value.month, value.day) * MS_PER_DAY
                + (value.hour * 3600 + value.minute * 60 + value.second) * 1000
                + value.microsecond // 1000)
    if isinstance(value, _dt.date):
        return days_from_civil(value.year, value.month, value.day) * MS_PER_DAY
    if type(value).__name__ == "datetime64":
        if str(value) == "NaT":
            return None
        return int(value.astype("datetime64[ms]").astype("int64"))
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    for precision in ("instant", "day", "month"):
        try:
            return parse(value, precision)[0]
        except ValueError:
            continue
    return None


# Stored form -------------------------------------------------------------------

def epoch_us(epoch_ms: int) -> int:
    """The stored ``timestamp[us]`` value for a wire ``epoch_ms``."""
    return int(epoch_ms) * 1000


def year_range_ms(year: int) -> tuple[int, int]:
    """First and last epoch ms of a historical year."""
    start = parse(int(year), "year")[0]
    return start, parse(1 if year == -1 else int(year) + 1, "year")[0] - 1


def period_start(epoch_ms: int, precision: str) -> int:
    """Floor an instant to the start of its period."""
    days = int(epoch_ms) // MS_PER_DAY
    if precision == "instant":
        return int(epoch_ms)
    if precision == "day":
        return days * MS_PER_DAY
    if precision == "week":
        return (days - ((days + 3) % 7)) * MS_PER_DAY
    year, month, _ = civil_from_days(days)
    if precision == "month":
        return days_from_civil(year, month, 1) * MS_PER_DAY
    if precision == "year":
        return days_from_civil(year, 1, 1) * MS_PER_DAY
    raise ValueError(f"unknown precision {precision!r}")


def period_year(epoch_ms: int, precision: str) -> int:
    """The historical year a row belongs to: the ISO week-year for weeks."""
    days = int(epoch_ms) // MS_PER_DAY
    if precision == "week":
        return to_historical(iso_week_of_days(days)[0])
    if precision not in PRECISIONS:
        raise ValueError(f"unknown precision {precision!r}")
    return to_historical(civil_from_days(days)[0])


# Labels ------------------------------------------------------------------------

def year_label(historical_year: int) -> str:
    return f"{-historical_year} BCE" if historical_year < 0 else str(historical_year)


def format(epoch_ms: int, precision: str) -> str:  # noqa: A001 - the design's name
    """Label a time at its declared precision, never finer."""
    epoch_ms = int(epoch_ms)
    days = epoch_ms // MS_PER_DAY
    year, month, day = civil_from_days(days)
    label_year = year_label(to_historical(year))
    if precision == "year":
        return label_year
    if precision == "month":
        return f"{_MONTHS[month - 1]} {label_year}"
    if precision == "week":
        week_year, week = iso_week_of_days(days)
        return f"Week {week}, {year_label(to_historical(week_year))}"
    if precision == "day":
        return f"{_MONTHS[month - 1]} {day}, {label_year}"
    if precision == "instant":
        ms_of_day = epoch_ms - days * MS_PER_DAY
        hours, rest = divmod(ms_of_day, 3_600_000)
        minutes, rest = divmod(rest, 60_000)
        seconds = rest // 1000
        return f"{_MONTHS[month - 1]} {day}, {label_year} {hours:02d}:{minutes:02d}:{seconds:02d} UTC"
    raise ValueError(f"unknown precision {precision!r}")
