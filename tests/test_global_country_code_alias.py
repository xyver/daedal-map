"""Shared country-code alias matching against selected Global Admin 0 identities."""

from mapmover.name_standardizer import NameStandardizer
from mapmover.runtime.geography_reference import load_country_code_aliases
from mapmover.runtime.reference_exchange import resolve_reference, resolve_references_batch
from mapmover.runtime.reference_identification import identify_reference_system


def test_kosovo_code_alias_uses_shared_global_identity(monkeypatch):
    from mapmover.runtime import global_admin0_query

    requested_codes = []

    def identities(codes):
        requested_codes.append(list(codes))
        return {"XKS": {"name": "Kosovo", "source_system": "global_full"}}

    monkeypatch.setattr(global_admin0_query, "load_global_admin0_identities", identities)
    assert load_country_code_aliases()["XKX"] == "XKS"
    assert NameStandardizer().get_country_code("XKX") == "XKS"

    single = resolve_reference(from_system="geoboundaries.code", value="XKX")
    assert single["ok"] is True
    assert single["input"] == "XKX"
    assert single["resolved_loc_id"] == "XKS"
    assert single["match_type"] == "admin_spine_code_alias"

    batch = resolve_references_batch([
        {"from_system": "geoboundaries.code", "value": "XKX"},
        {"from_system": "geoboundaries.code", "value": "XKS"},
    ])
    assert [row["resolved_loc_id"] for row in batch] == ["XKS", "XKS"]
    assert [row["match_type"] for row in batch] == ["admin_spine_code_alias", "admin_spine_exact"]

    identified = identify_reference_system(
        ["XKX"],
        expected={"system": "geoboundaries.code", "geo_level": "admin_0"},
        country_scope="GLOBAL",
    )
    assert identified["status"] == "matched"
    assert identified["candidates"][0]["sample_matches"] == [
        {"identifier": "XKX", "loc_ids": ["XKS"], "geo_level": "admin_0"}
    ]
    assert requested_codes == [["XKS"], ["XKS"], ["XKS"]]


def test_un_m49_is_scoped_to_reviewed_country_area_codes(monkeypatch):
    from mapmover.runtime import global_admin0_query
    from mapmover.runtime.geography_reference import load_un_m49_to_iso3

    mapping = load_un_m49_to_iso3()
    assert len(mapping) == 248
    assert mapping["124"] == "CAN"
    assert mapping["158"] == "TWN"
    assert "30" not in mapping  # Eastern Asia is an aggregate, not a country.
    assert "99041" not in mapping

    requested = []

    def identities(codes):
        requested.append(list(codes))
        return {code: {"name": code, "source_system": "global_full"} for code in codes}

    monkeypatch.setattr(global_admin0_query, "load_global_admin0_identities", identities)
    for value in ("124", "004", "158"):
        resolved = resolve_reference(from_system="un.m49", value=value)
        assert resolved["ok"] is True
        assert resolved["from_system"] == "un.m49"
        assert resolved["resolved_loc_id"] == {"124": "CAN", "004": "AFG", "158": "TWN"}[value]
    missing = resolve_reference(from_system="un.m49", value="30")
    assert missing["ok"] is False
    assert missing["error"]["code"] == "admin_spine_match_not_found"

    batch = resolve_references_batch([
        {"from_system": "un.m49", "value": "124"},
        {"from_system": "un.m49", "value": "30"},
    ])
    assert batch[0]["resolved_loc_id"] == "CAN"
    assert batch[1]["ok"] is False
    detected = identify_reference_system(
        ["124", "4"],
        expected={"system": "un.m49", "geo_level": "admin_0"},
        country_scope="GLOBAL",
    )
    assert detected["status"] == "matched"
    assert detected["candidates"][0]["system"] == "un.m49"
    assert requested


def test_m49_mcp_scope_is_global_input_only():
    from mapmover.routes.mcp import _convert_reference_scope_error

    request = {"from_system": "un.m49", "value": "124", "iso3": "GLOBAL"}
    assert _convert_reference_scope_error(request) is None
    for scope in ("CAN", "MARINE"):
        assert _convert_reference_scope_error({**request, "iso3": scope})["code"] == "scope_system_mismatch"
    reverse = {"iso3": "GLOBAL", "from_system": "loc_id", "value": "CAN", "to_system": "un.m49"}
    assert _convert_reference_scope_error(reverse)["code"] == "scope_system_mismatch"


def test_spanish_island_name_uses_selected_global_area(monkeypatch):
    from mapmover.runtime import geometry_catalog

    areas = [{"country_code": "FLK", "label": "Falkland Islands", "geometry_status": "available"}]
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {"global_admin_baseline": areas})
    result = resolve_reference(from_system="admin_boundary", iso3="GLOBAL", value="Islas Malvinas")
    assert result["resolved_loc_id"] == "FLK"
    areas.clear()
    assert not resolve_reference(from_system="admin_boundary", iso3="GLOBAL", value="Islas Malvinas")["ok"]

def test_islands_use_global_scope_without_relabeling_department(monkeypatch):
    from mapmover.runtime import geometry_catalog, reference_exchange as exchange
    from mapmover.foundation_helpers import load_reference_json
    config = load_reference_json("selected_discovery.json")["ARG"]
    profile = dict(config, country_code="ARG", release_status="published")
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {
        "country_profiles": [profile], "global_admin_baseline": [
        dict(country_code="FLK", label="Falkland Islands", geometry_status="available")]})
    monkeypatch.setattr(exchange, "_admin_text_result", lambda *a, **kw:
                        dict(ok=False, error="no direct admin-name match found"))
    result = resolve_reference(from_system="admin_boundary", iso3="ARG", value="Islas Malvinas")
    assert not result["ok"] and result["error"]["global_loc_id"] == "FLK"
    assert result["error"]["related_loc_id"] == "ARG-94-021"
