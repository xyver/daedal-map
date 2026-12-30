"""Batched country-scoped alias conversion and the identification output contract."""
from __future__ import annotations

import jsonschema

from contracts.mcp_geometry_contract import geometry_tool_output_schema
from mapmover.runtime import reference_exchange
from mapmover.runtime.reference_identification import identify_reference_system


def test_scoped_alias_batching_requires_route_and_no_relationship_artifact(monkeypatch):
    from mapmover.runtime import reference_graph as graph

    monkeypatch.setattr(graph, "exact_alias_system_route_available", lambda system, iso3: system != "unrouted")
    monkeypatch.setattr(reference_exchange, "_catalog_crosswalks", lambda country_scope: [
        {"execution_strategy": "direct_relationship_artifact", "source_system": "related", "target_system": "x"},
    ])
    cache = {}
    assert reference_exchange._scoped_alias_batchable("usa.census.2023.aiannhce", "USA", cache) is True
    assert reference_exchange._scoped_alias_batchable("unrouted", "USA", cache) is False
    assert reference_exchange._scoped_alias_batchable("related", "USA", cache) is False


def test_scoped_alias_values_resolve_in_one_batched_read(monkeypatch):
    from mapmover.runtime import reference_graph as graph

    calls = []
    monkeypatch.setattr(reference_exchange, "_scoped_alias_batchable", lambda system, iso3, cache: True)
    monkeypatch.setattr(reference_exchange, "_first_crosswalk_artifact", lambda **kwargs: None)
    monkeypatch.setattr(reference_exchange, "resolve_reference",
                        lambda **kwargs: (_ for _ in ()).throw(AssertionError("per-item path used")))

    def aliases(values, *, iso3, reference_system, limit, as_of=None):
        calls.append((tuple(values), iso3, reference_system))
        return [{"external_id": v, "reference_system": reference_system, "loc_id": f"USA-X-{v}"}
                for v in values if v != "9999"]

    monkeypatch.setattr(graph, "identify_aliases", aliases)
    monkeypatch.setattr(graph, "identities", lambda ids: [{"loc_id": i, "family": "f"} for i in ids])
    requests = [{"from_system": "sys.code", "value": v, "iso3": "USA"} for v in ("0010", "0020", "9999")]
    results = reference_exchange.resolve_references_batch(requests)

    assert calls == [(("0010", "0020", "9999"), "USA", "sys.code")]
    assert [r["ok"] for r in results] == [True, True, False]
    assert results[0]["resolved_loc_id"] == "USA-X-0010"
    assert results[2]["error"]["code"] == "reference_alias_not_found"


def test_unambiguous_identification_matches_the_published_output_schema():
    result = identify_reference_system(["01001020100", "06037101110"], expected={"system": "us_census_geoid"})
    assert result["status"] == "matched"
    assert "guidance" not in result and "clarification" not in result
    jsonschema.validate({"request_id": "r", "limit": 100, **result},
                        geometry_tool_output_schema("identify_reference_system"))


def test_us_zip_conversion_normalizes_and_distinguishes_zcta_absence(monkeypatch):
    from mapmover.runtime import reference_graph as graph

    calls = []

    def aliases(system, value, *, iso3, **kwargs):
        calls.append((system, value, iso3))
        return [{"loc_id": "USA-ZCTA-ALIAS"}] if value == "02134" else []

    monkeypatch.setattr(graph, "resolve_alias", aliases)
    monkeypatch.setattr(graph, "exact_alias_system_route_available", lambda *args: True)
    monkeypatch.setattr(graph, "identify_aliases", lambda *args, **kwargs: [])
    for value in ("2134", "02134-1234", "02134"):
        result = reference_exchange.convert_reference(from_system="zip", value=value)
        assert result["ok"]
        assert result["from"]["input"] == value
        assert result["from"]["normalized_input"] == "02134"
        assert result["results"][0]["value"] == "USA-ZCTA-ALIAS"
    for value in ("00501", "20500"):
        result = reference_exchange.convert_reference(from_system="postal code", value=value)
        assert result["error"]["code"] == "zcta_not_found"
        assert f"ZIP {value} has no match" in result["error"]["message"]
    assert calls == [(reference_exchange.US_ZCTA_GEOID_SYSTEM, value, "USA")
                     for value in ("02134", "02134", "02134", "00501", "20500")]
    assert reference_exchange.convert_reference(
        from_system="zip", value="02134-123"
    )["error"]["code"] == "invalid_us_zip"

    monkeypatch.setattr(graph, "exact_alias_system_route_available", lambda *args: False)
    result = reference_exchange.convert_reference(from_system="zip", value="00501")
    assert result["error"]["code"] == "reference_route_unavailable"


def test_county_fips_suggests_verified_padding_without_choosing_a_system(monkeypatch):
    from mapmover.runtime import reference_identification as identification

    county = "USA-CA-037"
    monkeypatch.setattr(reference_exchange, "list_reference_systems", lambda **kwargs: {"ok": True})
    monkeypatch.setattr(identification, "_reference_graph_candidates", lambda *args, **kwargs: [])
    monkeypatch.setattr(identification, "_admin_route_metadata_for_loc_ids",
                        lambda ids: {county: {"loc_id": county, "admin_level": 2}} if county in ids else {})

    result = identify_reference_system(["6037", "99999"], country_scope="USA")
    assert result["status"] == "unmatched"
    assert result["recommended_binding"] is None
    suggestion = next(warning for warning in result["warnings"]
                      if warning["code"] == "possible_county_fips_leading_zero_loss")
    assert suggestion["suggested_identifiers"] == {"6037": "06037"}
    retry = result["guidance"]["retry"]
    assert retry["arguments"]["identifiers"] == ["06037", "99999"]
    assert retry["arguments"]["expected"]["geo_level"] == "admin_2"
    jsonschema.validate({"request_id": "r", "limit": 100, **result},
                        geometry_tool_output_schema("identify_reference_system"))

    result = identify_reference_system(["06037"], country_scope="USA")
    assert result["status"] == "matched"
    assert result["recommended_binding"]["system"] == "us_census_geoid"
    assert result["next_call"]["arguments"]["value"] == "06037"

    result = identify_reference_system(["06999"], country_scope="USA")
    assert result["status"] == "unmatched"

    overlap = identification._candidate(
        system="overlay_zcta", identifiers=["06037"], matches={"06037": ["USA-ZCTA-TEST"]},
        levels={"06037": "zcta"}, method="reference_graph_exact_alias",
    )
    monkeypatch.setattr(identification, "_reference_graph_candidates", lambda *args, **kwargs: [overlap])
    result = identify_reference_system(["06037"], country_scope="USA")
    assert result["status"] == "ambiguous"
    assert result["recommended_binding"] is None
    assert result["guidance"]["retry"]["arguments"]["expected"]["geo_level"] == "admin_2"


def test_zip_aliases_keep_canonical_identity_and_do_not_invent_county(monkeypatch):
    from mapmover.runtime import reference_graph as graph
    from mapmover.runtime import loc_id_graph_info
    zcta = "USA-ZCTA-42223"
    def overlaps(ids, **kwargs):
        assert ids == [zcta] and kwargs["connection_family"] == "admin_2"
        return [{"connections": [{"loc_id": "USA-TN-125", "share_of_queried_place": .5514},
                                 {"loc_id": "USA-KY-047", "share_of_queried_place": .4486}]}]
    monkeypatch.setattr(loc_id_graph_info, "graph_info_items", overlaps)
    monkeypatch.setattr(graph, "resolve_alias", lambda *args, **kwargs: [{"loc_id": zcta}])
    for source in ("zip", "overlay_zcta", "zcta"):
        args = dict(iso3="USA", from_system=source, value="42223")
        result = reference_exchange.convert_reference(**args)
        assert result["results"][0]["value"] == zcta
        assert "2020 Census" in result["from"]["scope_note"]
        for target in ("admin_local", "us_census_geoid"):
            result = reference_exchange.convert_reference(**args, to_system=target)
            expected = ["47125", "21047"] if target == "us_census_geoid" else ["USA-TN-125", "USA-KY-047"]
            assert result["ok"] and [r["value"] for r in result["results"]] == expected
            assert result["results"][0]["share_of_zcta_area"] == .5514 and not result["truncated"]
            assert reference_exchange.convert_reference(**args, to_system=target, limit=1)["truncated"]
            result = reference_exchange.convert_reference(**args, to_system=target, target_admin_level="state")
            assert not result["ok"] and not result["results"]
            assert zcta in result["error"]["retry_hint"]
            assert "admin_2" in result["error"]["retry_hint"]


def test_column_candidates_and_coordinate_safety():
    from mapmover.runtime.dataset_column_selection import identify_dataset_geography as detect

    for name, value in [("code_insee", "75056"), ("commune", "Paris"), ("cod_mun", "3550308"), ("code_postal", "75001")]:
        item = detect([{"name": name, "values": [value]}])["candidates"][0]
        assert item["header"] == name and item["catalog"]["status"] == "not_checked"
    def pair(lat, lon):
        return detect([{"name": "lat", "values": lat}, {"name": "lon", "values": lon}])
    wrong = pair([40, -123], [-73, 49])
    assert not wrong["recommended_candidate_id"]
    assert wrong["warnings"][0]["code"] == "possible_swapped_coordinates"
    assert pair([49], [-123])["warnings"] == []
    assert pair([49], [2])["warnings"][0]["code"] == "coordinate_order_unverified"
    assert not pair([None, 49], [-123, None])["candidates"]


def test_county_batches_check_the_requested_edition(monkeypatch):
    from mapmover.runtime import detail_temporal_mcp, detail_temporal_release

    def lookup(selected, level, loc_id, *, as_of):
        assert level == 2 and as_of == "2012-01-01"
        if loc_id not in {"USA-AK-261", "USA-SD-113"}:
            raise KeyError(loc_id)
        return {"source_year": 2012}

    monkeypatch.setattr(detail_temporal_mcp, "selected", lambda *args: ({"route_based": True}, None))
    monkeypatch.setattr(detail_temporal_release, "read_identity_metadata", lookup)
    requests = [dict(from_system="us_census_geoid", value=v, iso3="USA", as_of="2012-01-01")
                for v in ("02261", "46113", "02999")]
    rows = reference_exchange.resolve_references_batch(requests)
    assert rows == [reference_exchange.resolve_reference(**q) for q in requests]
    assert [x.get("resolved_loc_id") for x in rows] == ["USA-AK-261", "USA-SD-113", None]
    assert rows[0]["source_vintage"] == "census_2012"
    assert rows[2]["error"]["code"] == "reference_not_found"


def test_static_dates_never_fall_through_to_current_results():
    for system, country, value in [("zip", "USA", "06604"), ("overlay_zcta", "USA", "06604"),
                                   ("usa.census.2020.zcta5.geoid", "USA", "06604"),
                                   ("admin.native_id", "GBR", "E09000033")]:
        args = dict(from_system=system, iso3=country, value=value, as_of="2020-06-01")
        for result in [reference_exchange.convert_reference(**args),
                       reference_exchange.convert_references_batch([args])[0],
                       reference_exchange.resolve_reference(**args),
                       reference_exchange.resolve_references_batch([args])[0]]:
            assert not result["ok"] and result["error"]["code"] == "unsupported_as_of"
            assert "2020-06-01" in result["error"]["message"] and not result["results"]


def test_official_header_families_and_sample_validation():
    from mapmover.runtime.dataset_column_selection import identify_dataset_geography

    def detect(header, *values, country=None):
        return identify_dataset_geography([{"name": header, "values": list(values)}], country_scope=country)

    for key, value, country in [("LAD23CD", "e09000033", "GBR"), ("MSOA21CD", "E02000001", "GBR"),
                                ("AGS", "09162000", "DEU"), ("PLZ", "10115", "DEU"),
                                ("CSDUID", "5915022", "CAN"), ("DAUID", "12345678", "CAN")]:
        result = detect(key, value, country=country)
        assert result["recommended_candidate_id"] and result["candidates"][0]["formatMatchRate"] == 1
    assert not detect("zip", "report.zip")["candidates"]
    mixed = detect("zip", "06604", "report.zip")
    assert not mixed["recommended_candidate_id"] and mixed["candidates"][0]["formatMatchRate"] == 0.5
    assert not detect("country_code", "NA", "DE")["recommended_candidate_id"]
    assert not detect("AGS", "09162000", country="GBR")["recommended_candidate_id"]


def test_absent_shape_bank_does_not_advertise_free_access():
    from mapmover.runtime.geometry_catalog import free_shape_access_summary
    summary = free_shape_access_summary([])
    assert summary["metadata"] == summary["polygon"] == "none"
    assert summary["policy_status"] == "no_selected_bank"


def test_dateline_box_explains_split_and_uk_codes_normalize():
    import pytest
    from mapmover.runtime.bbox_geometry import rectangle_bounds
    with pytest.raises(ValueError, match="split.*180"):
        rectangle_bounds([{"lat": y, "lon": x} for x in (179, -179) for y in (10, 11)])
    assert reference_exchange._normalize_source_loc_id("admin.native_id", "e09000033", "GBR") == "E09000033"
