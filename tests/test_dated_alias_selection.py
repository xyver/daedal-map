"""Dated alias systems: one code system across source editions.

Rows carry valid_from/valid_to edition-selection boundaries (one row per held
edition). The reader returns the edition in force at as_of, the current edition
when undated, and reports the time-edge status.
"""
from __future__ import annotations

import pytest

from mapmover.runtime import reference_exchange, reference_graph
from mapmover.runtime.reference_graph import parse_as_of, select_dated_aliases

SYSTEM = "usa.census.aiannhce"
VINTAGE = {2023: "census_cartographic_2023_aiannh_500k", 2025: "census_tiger_2025_aiannh",
           2026: "census_tiger_geopackage_2026_aiannh"}
EDITIONS = (2023, 2025, 2026)
HOLDINGS = {"0990": (2023,), "3015": (2025, 2026), "8700": (2023, 2025),
            "3075": (2026,), "3695": (2025, 2026)}


def dated_rows(codes=None):
    rows = []
    for code, years in HOLDINGS.items():
        if codes and code not in codes:
            continue
        for year in years:
            following = [later for later in EDITIONS if later > year]
            rows.append({"reference_system": SYSTEM, "external_id": code, "loc_id": f"USA-AIANNH-{code}",
                         "alias_type": "official_identifier", "source_vintage": VINTAGE[year],
                         "valid_from": f"{year}-01-01",
                         "valid_to": f"{following[0]}-01-01" if following else None})
    return rows


def pick(code, as_of=None):
    return select_dated_aliases(dated_rows({code}), as_of)


def test_parse_as_of_accepts_year_month_and_date():
    assert parse_as_of("2024").isoformat() == "2024-01-01"
    assert parse_as_of("2024-07").isoformat() == "2024-07-01"
    assert parse_as_of("2024-07-15").isoformat() == "2024-07-15"
    assert parse_as_of(None) is None
    with pytest.raises(ValueError):
        parse_as_of("July 2024")


def test_undated_rows_pass_through_unchanged():
    row = {"reference_system": "usa.usgs.wbd.huc", "external_id": "01", "loc_id": "X"}
    assert select_dated_aliases([row], "2024-01-01") == [row]


def test_in_force_edition_exact_and_carried_forward():
    exact, = pick("8700", "2025-06-01")
    assert (exact["year_selection"], exact["source_vintage"], exact["double_check"]) == (
        "exact", VINTAGE[2025], False)
    carried, = pick("0990", "2024-03-01")  # no 2024 edition; 2023 stays in force
    assert (carried["year_selection"], carried["source_vintage"], carried["double_check"]) == (
        "previous_available", VINTAGE[2023], True)
    assert carried["requested_as_of"] == "2024-03-01" and carried["in_force"] is True


def test_code_new_in_a_later_edition_is_next_available():
    row, = pick("3695", "2024-03-01")
    assert (row["year_selection"], row["source_vintage"], row["double_check"]) == (
        "next_available", VINTAGE[2025], True)


def test_code_absent_from_the_edition_in_force_is_not_in_force():
    row, = pick("8700", "2026-02-01")
    assert (row["year_selection"], row["in_force"], row["valid_to"]) == ("no_edition", False, "2026-01-01")


def test_undated_lookup_returns_current_or_last_edition():
    current, = pick("3075")
    assert (current["year_selection"], current["double_check"]) == ("current", False)
    retired, = pick("0990")
    assert (retired["year_selection"], retired["source_vintage"], retired["double_check"]) == (
        "previous_available", VINTAGE[2023], True)


def test_batched_conversion_selects_the_edition_per_as_of(monkeypatch):
    """The batched alias read keeps one discovery read per (system, country, as_of)."""
    calls = []

    def fake_identify_aliases(values, *, iso3=None, reference_system=None, limit=500,
                              cancelled=None, as_of=None):
        calls.append((tuple(values), iso3, reference_system, as_of))
        return select_dated_aliases(dated_rows(set(values)), as_of)

    def fake_identities(loc_ids):
        return [{"loc_id": loc_id, "family": "indigenous_land_or_region", "admin_level": None}
                for loc_id in loc_ids]

    monkeypatch.setattr(reference_graph, "identify_aliases", fake_identify_aliases)
    monkeypatch.setattr(reference_graph, "identities", fake_identities)
    monkeypatch.setattr(reference_exchange, "_first_crosswalk_artifact", lambda **_: None)
    monkeypatch.setattr(reference_exchange, "_scoped_alias_batchable", lambda *_: True)
    requests = [
        {"from_system": SYSTEM, "value": "0990", "iso3": "USA", "as_of": "2024-05-01"},
        {"from_system": SYSTEM, "value": "3695", "iso3": "USA", "as_of": "2024-05-01"},
        {"from_system": SYSTEM, "value": "8700", "iso3": "USA", "as_of": "2026-05-01"},
        {"from_system": SYSTEM, "value": "3075", "iso3": "USA"},
    ]
    results = reference_exchange.resolve_references_batch(requests)
    assert sorted(call[3] or "" for call in calls) == ["", "2024-05-01", "2026-05-01"]
    first, second, ended, current = results
    assert first["resolved_loc_id"] == "USA-AIANNH-0990" and first["year_selection"] == "previous_available"
    assert second["resolved_loc_id"] == "USA-AIANNH-3695" and second["year_selection"] == "next_available"
    assert ended["ok"] is False and ended["error"]["code"] == "reference_alias_not_in_force"
    assert ended["error"]["last_loc_ids"] == ["USA-AIANNH-8700"]
    assert current["resolved_loc_id"] == "USA-AIANNH-3075" and current["year_selection"] == "current"
