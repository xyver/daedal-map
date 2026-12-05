"""Import kit identity rules.

Examples are the design's own: Fairfax County, Huey IL, ZIP 22030, the
Canadian census divisions that repeated their parent's code, GLOBAL's
geoBoundaries IDs, and reused codes with ordinals.
"""

from __future__ import annotations

import pytest

from import_kit import ids


def test_compose_follows_the_formula():
    assert ids.compose_loc_id("USA-VA", None, "059") == "USA-VA-059"
    assert ids.compose_loc_id("USA-IL", "PLACE", "36477") == "USA-IL-PLACE-36477"
    assert ids.compose_loc_id("USA", "ZCTA", "22030") == "USA-ZCTA-22030"
    assert ids.compose_loc_id(None, None, "USA") == "USA"


@pytest.mark.parametrize("parent, system, code", [
    ("USA-VA", None, "05-9"),
    ("USA-VA", None, "059a"),
    ("USA", "zcta", "22030"),
    (None, "ZCTA", "22030"),
])
def test_compose_rejects_parts_an_id_cannot_hold(parent, system, code):
    with pytest.raises(ValueError):
        ids.compose_loc_id(parent, system, code)


def test_codes_from_native_values():
    assert ids.code_from_native("5350001.01") == "535000101"
    assert ids.code_from_native("2a") == "2A"
    assert ids.code_from_native("Ile-de-France") == "ILEDEFRANCE"
    assert ids.strip_parent_code("4801", "48") == "01"
    assert ids.strip_parent_code("51059", "51") == "059"
    with pytest.raises(ValueError):
        ids.strip_parent_code("1001", "48")


def test_reuse_ordinals():
    assert ids.with_reuse_ordinal("01", 1) == "01"
    assert ids.with_reuse_ordinal("01", 2) == "01R2"
    assert ids.compose_loc_id("CAN-ON", "HR", ids.with_reuse_ordinal("3501", 3)) == "CAN-ON-HR-3501R3"


def test_roots_by_unit():
    assert ids.root_belongs_to_unit("USA-VA-059", "USA")
    assert not ids.root_belongs_to_unit("CGNDB-ABCDE", "CAN")
    assert ids.root_belongs_to_unit("USA-G166186276B-G252423323B", "GLOBAL")
    assert ids.root_belongs_to_unit("MARINE-IHO-240001002", "MARINE")
    assert not ids.root_belongs_to_unit("IHO1953-240001002", "MARINE")


def _place(loc_id, parent, code, *, system=None, family="administrative", level=None, name="x"):
    return {"loc_id": loc_id, "parent_loc_id": parent, "system": system, "code": code,
            "family": family, "level": level, "name": name}


USA_TOKENS = {"PLACE": "place_or_municipality", "ZCTA": "postal_area"}


def test_a_clean_unit_passes():
    rows = [
        _place("USA", None, "USA", level=0),
        _place("USA-IL", "USA", "IL", level=1),
        _place("USA-IL-027", "USA-IL", "027", level=2),
        _place("USA-IL-PLACE-36477", "USA-IL", "36477", system="PLACE", family="place_or_municipality"),
        _place("USA-ZCTA-22030", "USA", "22030", system="ZCTA", family="postal_area"),
    ]
    assert ids.check_places(rows, "USA", tokens=USA_TOKENS) == []


def test_global_admin0_places_have_no_parent():
    rows = [
        _place("GLOBAL", None, "GLOBAL", level=0),
        _place("USA", None, "USA", level=0),
        _place("USA-G166186276B", "USA", "G166186276B", level=1),
    ]
    assert ids.check_places(rows, "GLOBAL") == []


def test_marine_water_body_spine_has_nine_admin0_roots():
    rows = [_place("MARINE", None, "MARINE", family="water_body", level=-1)]
    rows += [_place(f"MARINE-{code}", "MARINE", code, family="water_body", level=0)
             for code in ("XOA", "XOI", "XON", "XOP", "XOS", "XLG", "MRG23619", "MRG23621", "MRG23623")]
    rows.append(_place("MARINE-XOA-MRG24001", "MARINE-XOA", "MRG24001", family="water_body", level=1))
    rows.append(_place("MARINE-XOA-IHO-240001002", "MARINE-XOA", "240001002",
                       system="IHO", family="named_feature"))
    assert ids.check_places(rows, "MARINE", tokens={"IHO": "named_feature"}) == []
    rows[-2]["family"] = "administrative"
    assert ("MARINE-XOA-MRG24001", "system") in {
        (issue.loc_id, issue.rule) for issue in ids.check_places(rows, "MARINE", tokens={"IHO": "named_feature"})}


def test_each_identity_rule_reports():
    rows = [
        _place("USA", None, "USA", level=0),
        _place("USA-IL", "USA", "IL", level=1),
        _place("USA-IL", "USA", "IL", level=1),
        _place("USA-IL-17027", "USA-IL", "027", level=2),
        _place("USA-IL-031", "USA-IL", "031", level=3),
        _place("USA-OH-001", "USA-OH", "001", level=2),
        _place("USA-IL-UNSD-04770", "USA-IL", "04770", system="UNSD", family="school_district"),
        _place("USA-IL-PLACE-1", "USA-IL", "1", system="PLACE", family="postal_area"),
        _place("USA-ZCTA-99999", "USA", "99999", system="ZCTA", family="postal_area"),
        _place("USA-POSTAL", "USA", "POSTAL", family="postal_area"),
        _place("CAN-AB", None, "AB", level=1),
    ]
    issues = ids.check_places(rows, "USA", tokens=USA_TOKENS, placeholder_codes={"99999"})
    rules = {(issue.loc_id, issue.rule) for issue in issues}
    assert ("USA-IL", "unique") in rules
    assert ("USA-IL-17027", "compose") in rules
    assert ("USA-IL-031", "level") in rules
    assert ("USA-OH-001", "parent") in rules
    assert ("USA-IL-UNSD-04770", "token") in rules
    assert ("USA-IL-PLACE-1", "token") in rules
    assert ("USA-ZCTA-99999", "placeholder") in rules
    assert ("USA-POSTAL", "system") in rules
    assert ("CAN-AB", "format") in rules
    assert ("CAN-AB", "parent") in rules


def test_token_may_not_equal_a_spine_code_in_its_position():
    rows = [
        _place("FRA", None, "FRA", level=0),
        _place("FRA-75", "FRA", "75", level=1),
        _place("FRA-75-001", "FRA", "001", system="75", family="postal_area"),
    ]
    rules = {(issue.loc_id, issue.rule) for issue in
             ids.check_places(rows, "FRA", tokens={"75": "postal_area"})}
    assert ("FRA-75-001", "token") in rules


def test_registry_rules():
    issues = ids.check_token_registry(
        {"USA": {"ZCTA": "postal_area", "ZCTA2020": "postal_area", "CD119": "electoral",
                 "UAC20": "urban_area", "bad-token": "x"}})
    flagged = {issue.detail.split("'")[1] for issue in issues}
    assert flagged == {"ZCTA2020", "bad-token"}
