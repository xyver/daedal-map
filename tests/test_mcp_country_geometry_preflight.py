"""Admin 0 inline limits must leave unrelated graph and error rows alone."""


def test_country_inline_limit_distinguishes_missing_levels_from_zero():
    from mapmover.routes.mcp import _is_country_shape_request

    assert _is_country_shape_request({"loc_id": "MEX"})
    assert _is_country_shape_request({"loc_id": "CAN", "admin_level": None})
    assert _is_country_shape_request({"loc_id": "CAN-ROOT", "admin_level": 0})
    assert _is_country_shape_request({"loc_id": "MEX-ROOT", "admin_level": "0"})
    assert not _is_country_shape_request({"loc_id": "MEX-09-015", "admin_level": 2})
    assert not _is_country_shape_request({"loc_id": "MEX-PLACE-010010094", "admin_level": None})
    assert not _is_country_shape_request({"loc_id": "MEX-09-015", "shape_access_error": True})
def test_compact_country_discovery_uses_matching_graph_and_keeps_explicit_exclusions():
    from contracts.geometry_catalog import published_geometry_catalog_records as rows
    profile = dict(country_code="GBR", label="United Kingdom", release_profile="selected_display",
                   release_status="approved_for_publication", release_id="build", detail_release_id="build",
                   profile_id="build", reference_graph_manifest_sha256="a"*64,
                   available_family_ids=["administrative", "place"])
    coverage = dict(country_code="GBR", graph_manifest_sha256="a"*64,
                    available_family_ids=["administrative", "place"],
                    families=[dict(family_id="administrative"), dict(family_id="place", available=False)])
    catalog = dict(country_profiles=[profile], country_family_coverage=[coverage])
    assert rows(catalog, "country_profiles")[0]["profile_id"] == "united-kingdom"
    assert [f["available"] for f in rows(catalog, "country_family_coverage")[0]["families"]] == [True, False]
    assert "available" not in coverage["families"][0]
    coverage["graph_manifest_sha256"] = "b"*64
    assert "available" not in rows(catalog, "country_family_coverage")[0]["families"][0]

