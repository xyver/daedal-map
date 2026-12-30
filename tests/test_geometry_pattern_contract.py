"""Cross-route invariants for free geographic identification."""
from datetime import date

import pytest

from mapmover.runtime import (detail_temporal_mcp, detail_temporal_release, graph_name_lookup,
                              geography_relationships as relations, loc_id_resolution as names,
                              reference_exchange as exchange, reference_graph)
from mapmover.runtime.dataset_column_selection import identify_dataset_geography as profile


@pytest.mark.parametrize("country,header,value", [
    ("USA", "County FIPS Code", "06075"), ("USA", "County Name", "Orange"),
    ("AUS", "SA2_CODE_2021", "101021007"), ("BRA", "c\xf3digo_ibge", "3550308"),
    ("BRA", "munic\xedpio", "Recife"), ("CAN", "City", "Montr\xe9al"),
    ("CAN", "Country", "Canada"), ("GBR", "MSOA11CD", "E02000001"),
    ("CAN", "CSDUID", "1234567"), ("DEU", "AGS", "09162000"),
])
def test_header_roles_and_vintages(country, header, value):
    for label in (header, "Destination." + header, "work_" + header + "_2024"):
        result = profile([{"name": label, "values": [value]}], country_scope=country)
        assert result["recommended_candidate_id"], label


def test_multiple_fields_or_bad_values_are_not_autoselected():
    both = profile([{"name": "County FIPS Code", "values": ["06075"]},
                    {"name": "County Name", "values": ["San Francisco"]}], country_scope="USA")
    assert len(both["candidates"]) == 2 and not both["recommended_candidate_id"]
    for country, header, sample in [("CAN", "userUID", "1234567"), ("USA", "zip", "report.zip"),
                                    ("AUS", "SA2_CODE_2021", "123"), ("USA", "id", "12345"),
                                    ("USA", "county_population", "12000")]:
        assert not profile([{"name": header, "values": [sample]}],
                           country_scope=country)["recommended_candidate_id"]


@pytest.mark.parametrize("system,value,iso3", [
    ("admin_name", "Cumberland", "GBR"), ("admin_name", "Sudan", "GLOBAL"),
    ("un.m49", "728", "GLOBAL"), ("zip", "06604", "USA"),
])
def test_unsupported_dates_never_supply_current_identity(monkeypatch, system, value, iso3):
    monkeypatch.setattr(detail_temporal_mcp, "selected", lambda _: None)
    request = dict(from_system=system, value=value, iso3=iso3, as_of="2005-06-01")
    for row in (exchange.convert_reference(**request), exchange.convert_references_batch([request])[0]):
        assert not row["ok"] and row["error"]["code"] == "unsupported_as_of", row


@pytest.mark.parametrize("child,first", [("USA-CO-014", 2002), ("USA-CT-110", 2022)])
def test_comparison_before_observation(monkeypatch, child, first):
    parent = child.rsplit("-", 1)[0]
    monkeypatch.setattr(reference_graph, "identity_at", lambda key, *a, **kw:
                        {"loc_id": key, "geography_family": "admin_2", "valid_from": "1900-01-01"})
    monkeypatch.setattr(reference_graph, "lifecycle_info", lambda key, **kw:
                        {"identity_history": {"first_observed_year": first if key == child else 1900}})
    for successors in [False, True]:
        result = relations.compare_geographies(child, parent, as_of=date(first - 1, 6, 1),
            include_successors=successors, resolution_fetcher=lambda key: {"ok": True, "loc_id": key})
        assert result["temporal_relation"] == "coexistence_unknown", result
        assert result["spatial_relation"] == "unknown"


def test_reviewed_alias_must_exist_in_selected_edition(monkeypatch):
    assert names.reviewed_admin_alias("Mass.", "USA")[0]["name"] == "Massachusetts"
    assert not names.reviewed_admin_alias("Mass", "USA")[0]
    assert names.reviewed_admin_alias("Philly", "USA")[1] == "USA-PA"
    assert not names.reviewed_admin_alias("Philly", "USA", None, "USA-NY")[0]
    monkeypatch.setattr(graph_name_lookup, "spine_candidates", lambda *a, **kw: {"status": "unmatched"})
    def lookup(selected, label, *, as_of, levels):
        if label == "Massachusetts" and levels == (1,) and as_of == "2020-01-01":
            return [{"loc_id": "USA-MA", "admin_level": 1, "source_year": 2020}]
        return []
    monkeypatch.setattr(detail_temporal_release, "find_admin_name", lookup)
    monkeypatch.setattr(detail_temporal_mcp, "selected", lambda _: ({}, {}))
    request = dict(from_system="admin_name", value="Mass.", iso3="USA")
    assert exchange.resolve_reference(**request, as_of="2020")["resolved_loc_id"] == "USA-MA"
    assert not exchange.resolve_reference(**request, as_of="1990")["ok"]


@pytest.mark.parametrize("country,value", [("DEU", "1001"), ("FRA", "1004"), ("ITA", "58091"),
                                            ("MEX", "9015"), ("DEU", "9162000")])
def test_verified_leading_zero_collision(monkeypatch, country, value):
    from mapmover.runtime import reference_identification as identification

    def aliases(values, **kwargs):
        assert set(values) == {value, "0" + value}
        return [{"external_id": code, "reference_system": "admin.native_id",
                 "loc_id": country + "-A-" + code} for code in values]

    monkeypatch.setattr(reference_graph, "identify_aliases", aliases)
    result = exchange.resolve_reference(from_system="admin.native_id", iso3=country, value=value)
    assert result["error"]["suggested_identifier"] == "0" + value
    from mapmover.runtime import admin_spine_query
    import pandas as pd

    monkeypatch.setattr(admin_spine_query, "load_route_rows_by_loc_ids",
                        lambda *args: pd.DataFrame())
    batch = exchange.convert_references_batch([dict(from_system="admin.native_id", value=value, iso3=country)])
    assert batch[0]["error"]["suggested_identifier"] == "0" + value
    detected = identification.identify_reference_system([value], country_scope=country,
                                                        expected={"system": "admin.native_id"})
    assert detected["status"] == "ambiguous" and not detected["recommended_binding"]
    assert detected["clarification"]["required"]
    suggestions = {}
    identification._reference_graph_candidates([value], country_scope=country,
        reference_system="admin.native_id", padding_matches=suggestions)
    assert suggestions == {value: "0" + value}


def test_shared_country_and_local_spellings():
    assert "Namibia" in names.country_scope_guidance("NA")
    assert not names.resolve_country_name("na", allow_iso2=True)
    assert set(graph_name_lookup.name_keys("St Louis County")["exact"]) == set(
        graph_name_lookup.name_keys("Saint Louis County")["exact"])


def test_field_roles_across_french_units_and_decoy_values():
    for label, value in [("nom_commune", "Lyon"), ("num_departement", "2A"),
                         ("Code officiel g\xe9ographique", "75056"), ("libell\xe9 R\xe9gion", "Bretagne"),
                         ("commune_code_2023", "2A004")]:
        assert profile([{"name": label, "values": [value]}], country_scope="FRA")["status"] == "matched"
    for label in ("state_code", "county_code", "city_tax", "country_manager", "zip_file_size"):
        assert not profile([{"name": label, "values": ["A", "B"]}], country_scope="USA")["recommended_candidate_id"]


def test_global_reporting_review_uses_shared_aliases_and_exact_hits(monkeypatch):
    from mapmover.runtime.global_admin_shallow_query import global_point_review
    from mapmover.routes.mcp import _shape_resolve_point_payload
    from mapmover.runtime import geometry_catalog
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    parent = {"loc_id": "USA", "name": "United States", "admin_level": 0}
    stack = [parent, {"loc_id": "USA-G1", "name": "United States Virgin Islands", "admin_level": 1}]
    review = global_point_review(stack, ["USA"])
    assert review["issues"][0]["candidate_loc_id"] == "VIR"
    assert global_point_review([parent], ["USA"])["reason"] == "country_only"
    assert global_point_review(stack, ["USA", "VIR"])["conflicts"][0]["candidate_loc_ids"] == ["USA", "VIR"]
    assert not global_point_review([parent, {"name": "Colorado"}], ["USA"])
    row = _shape_resolve_point_payload({"country": parent, "matched": stack[-1], "stack": stack,
        "point": {"lon": -64.93, "lat": 18.342}, "query_layout": "global_admin0_2_point",
        "geometry_review": review}, "test")
    assert row["join_guidance"]["verification_required"]
    assert "verify_reporting_area" in {w["code"] for w in row["warnings"]}


def test_preactivation_hides_parent_and_edges(monkeypatch):
    from mapmover.runtime import loc_id_graph_info as info, geometry_catalog
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *a, **kw: None)
    monkeypatch.setattr(info, "indexed_public_alias_candidates", lambda _: {})
    monkeypatch.setattr(info, "identities", lambda *a, **kw: [
        {"loc_id": "USA-CO-014", "geography_family": "admin_2", "parent_loc_id": "USA-CO"}])
    monkeypatch.setattr(info, "lifecycle_info", lambda *a, **kw: {
        "identity_history": {"code_active_from": "2001-11-15", "first_observed_year": 2002}})
    row = info.graph_info_items(["USA-CO-014"], as_of=date(2000, 6, 1))[0]
    assert row["error"]["code"] == "not_found" and not row.get("parent_id") and not row.get("connections")


def test_mixed_dated_preflight_preserves_valid_rows_and_never_reads_current_shapes(monkeypatch):
    api = detail_temporal_mcp
    monkeypatch.setattr(api, "_read", lambda key, *a: None if key == "OLD" else (
        {"loc_id": key, "admin_level": 1, "source_year": 2010}, {}))
    monkeypatch.setattr(api, "_bank", lambda *a: "selected")
    rows = api.access_rows(["OLD", "CURRENT"], as_of="2010-01-01",
                           legacy_reader=lambda *a: pytest.fail("undated read"))
    assert rows[1]["bank_id"] == "selected"
    monkeypatch.setattr(api, "declaration", lambda key: None)
    result = api.references(["OLD"], as_of="2010-01-01", preselected_rows=rows)
    assert result["results"][0]["error"]["code"] == "source_edition_unavailable"


@pytest.mark.parametrize("label,expected", [("Macau Special Administrative Region", "MAC"),
                                            ("Hong Kong Special Administrative Region", "HKG"),
                                            ("Macao Special Administrative Region", "MAC")])
def test_reporting_area_long_forms(label, expected):
    from mapmover.runtime.global_admin_shallow_query import global_point_review
    review = global_point_review([{"loc_id": "CHN"}, {"name": label, "loc_id": "CHN-G1"}], ["CHN"])
    assert review["issues"][0]["candidate_loc_id"] == expected


def test_district_hold_is_source_specific():
    from mapmover.runtime.global_admin_spine_policy import admitted_admin_match, district_metadata
    old = "COG-G167827341B35635210457277-G21427508B97285860455499"
    assert not admitted_admin_match(old, 2)
    assert admitted_admin_match(old.rsplit("-", 1)[0], 1)
    assert admitted_admin_match(old.replace("1427508", "9999999"), 2)
    assert admitted_admin_match(old.replace("COG", "COD"), 2)
    key = "UKR-G114850775B26941409899318-G274538382B46853229377150"
    assert district_metadata(key, {"UKR-ADM2-74538382": "2006"})["source_year"] == 2006
    assert "source_year" not in district_metadata(key, {"UKR-ADM2-999": "2026"})


def test_plz_precedes_unrelated_exact_aliases():
    from mapmover.runtime.reference_identification import identify_reference_system
    profile_result = profile([{"name": "PLZ", "values": ["10115"]}], country_scope="DEU")
    assert profile_result["warnings"][0]["code"] == "postal_conversion_unavailable"
    result = identify_reference_system(["10115"], country_scope="DEU", dataset_context={"column_name": "PLZ"})
    assert result["error"]["code"] == "postal_conversion_unavailable"
    assert not result.get("recommended_binding")
