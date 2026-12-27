from unittest.mock import patch
from mapmover.routes.mcp import _shape_resolve_point_payload


def test_temporal_point_exposes_selected_admin_product_and_url():
    release = 'geometry/units/TST/releases/r1/'
    catalog = {
        'country_profiles': [{'country_code': 'TST', 'label': 'Test Country',
                              'release_id': 'r1', 'release_status': 'published',
                              'detail_temporal_release': {'path': release + 'selected/temporal_access'},
                              'admin_levels': [{'level': 0, 'label': 'Country'}]}],
        'geometry_banks': [{'scope': 'TST', 'family_id': 'administrative', 'bank_id': 'admin',
                            'geometry_path': release + 'selected/admin.parquet'}],
        'family_edition_index': [{'scope_id': 'TST', 'family_id': 'administrative',
                                  'bank_id': 'admin', 'admin_level': 0, 'edition_year': 2026,
                                  'source_release_id': release + 'source_partitions/2026/manifest.json',
                                  'source_product': 'Test boundaries',
                                  'source_reference_url': 'https://example.test/boundaries'}],
    }
    raw = {'country': {'loc_id': 'TST'}, 'matched': {'loc_id': 'TST', 'admin_level': 0},
           'stack': [{'loc_id': 'TST', 'admin_level': 0, 'name': 'TST'}],
           'selected_source_years': {'0': 2026}}
    with patch('mapmover.runtime.geometry_catalog.load_geometry_catalog', return_value=catalog):
        result = _shape_resolve_point_payload(raw, 'test-request')
    assert result['matched']['source_product'] == 'Test boundaries'
    assert result['matched']['source_evidence_url'] == 'https://example.test/boundaries'
    assert result['stack'][0]['source_year'] == 2026


def test_global_point_exposes_country_handoff_without_borrowing_country_provenance():
    catalog = {"country_profiles": [{
        "country_code": "TST", "label": "Test Country", "release_id": "r1",
        "release_status": "published", "detail_temporal_release": {"path": "temporal"},
        "admin_levels": [{"level": 0}, {"level": 1}, {"level": 3}],
    }]}
    row = {"loc_id": "TST-G123", "admin_level": 1}
    raw = {
        "country": {"loc_id": "TST"}, "matched": row, "stack": [row],
        # This is the current fallback emitted by global_admin0_query, rather
        # than the Admin0-2 shallow reader's layout name.
        "point": {"lat": 1, "lon": 2}, "query_layout": "global_admin0_point",
    }
    with (
        patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value=catalog),
        patch("mapmover.runtime.detail_temporal_mcp.selected") as selected,
    ):
        result = _shape_resolve_point_payload(raw, "test-request")
    selected.assert_not_called()
    assert result["matched"]["loc_id"] == "TST-G123"
    assert result["deeper_country_scope"]["max_admin_level"] == 3
    assert result["deeper_country_scope"]["next_call"]["arguments"]["scope_id"] == "TST"


def test_snapshot_handoff_preserves_coordinates_and_source_name():
    profile = {"country_code": "DEU", "label": "Germany", "admin_levels": [{"level": 1, "label": "Admin 1"}]}
    rows = [{"loc_id": "DEU", "name": "Deutschland", "admin_level": 0},
            {"loc_id": "DEU-09", "admin_level": 1, "vintage": "2026-01-01"}]
    raw = dict(country={"loc_id": "DEU"}, stack=rows, matched=rows[-1], query_layout="admin_0_3",
               point={"lon": 11.575, "lat": 48.137}, deeper_available=True,
               available_deeper_admin_levels=["admin_4", "admin_5"])
    with patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value={"country_profiles": [profile]}):
        result = _shape_resolve_point_payload(raw, "test")
        assert result["deep_point_call"]["arguments"] == dict(
            shallow_loc_id="DEU-09", family="administrative", **raw["point"])
        assert result["stack"][0]["source_name"] == "Deutschland"
        assert result["stack"][0]["name"] == "Germany"
        assert result["matched"]["level_label"] == "State"
        assert result["matched"]["source_edition"]["source_vintage"] == "2026-01-01"
        raw["available_deeper_admin_levels"] = ["admin_3"]
        assert "deep_point_call" not in _shape_resolve_point_payload(raw, "test")

def test_usa_point_warns_about_current_and_historical_census_tracts():
    examples = [
        ("995201", None, "water_only_census_tract"),
        ("995200", "2012-01-01", "water_only_census_tract"),
        ("990100", None, "possible_water_only_census_tract"),
        ("980101", "2020-01-01", "possible_special_use_census_tract"),
        ("940800", None, None),
    ]
    with patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value={}):
        for tract, as_of, expected_code in examples:
            row = {"loc_id": f"USA-MI-001-{tract}", "admin_level": 3,
                   "source_year": int(as_of[:4]) if as_of else 2025}
            result = _shape_resolve_point_payload(
                {"country": "USA", "matched": row, "stack": [row], "as_of": as_of,
                 "point": {"lat": 45.0, "lon": -83.0}},
                "test",
            )
            assert result["matched"]["loc_id"] == row["loc_id"]
            if expected_code:
                warning, = result["warnings"]
                assert warning["code"] == expected_code
                assert warning["loc_id"] == row["loc_id"]
                assert "govinfo.gov" in warning["source_url"]
            else:
                assert "warnings" not in result


def test_four_corners_note_requires_proximity_to_the_surveyed_monument():
    row = {"loc_id": "USA-CO", "admin_level": 1}
    review = {"geometry_review_required": True}
    raw = {"country": "USA", "matched": row, "stack": [row], "geometry_review": review}
    with patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value={}):
        for lon, lat, near in [
            (-109.0452, 36.999, True),
            (-109.0456, 36.9995, True),
            (-109.0468, 36.9990, False),
            (-109.05, 37.0, False),
            (-109.0, 37.0, False),
        ]:
            result = _shape_resolve_point_payload({**raw, "point": {"lon": lon, "lat": lat}}, "test")
            assert result["geometry_review"] == review
            assert result["matched"]["loc_id"] == row["loc_id"]
            assert bool(result.get("warnings")) is near
            if near:
                assert result["warnings"][0]["code"] == "near_four_corners_monument"

        result = _shape_resolve_point_payload(
            {**raw, "country": "CAN", "point": {"lon": -109.0452, "lat": 36.999}}, "test"
        )
        assert "warnings" not in result


def test_named_water_check_keeps_country_scope_and_current_marine_date():
    from mapmover.routes.mcp import _country_water_lookup

    hit = {"point": {"lat": 60, "lon": -85}, "matched": {"loc_id": "CAN-NU-6204-030"}, "as_of": "2021"}
    miss = {"point": {"lat": 43.6, "lon": -77.9}, "error": {"code": "no_point_overlap"}}
    with patch("mapmover.routes.mcp._marine_point_routes", return_value=({"water_body"}, True)):
        for country in ("CAN", "USA", "AUS"):
            for result in (hit, miss):
                follow = _country_water_lookup(country, [result])["water_lookup"]
                assert follow["status"] == "not_checked"
                assert follow["arguments"] == {"scope_id": "MARINE", "family": "water_body", **result["point"]}
        assert hit["matched"]["loc_id"] == "CAN-NU-6204-030"
        assert miss["error"]["code"] == "no_point_overlap"
        bulk = _country_water_lookup("CAN", [hit, miss], batch=True)["water_lookup"]
        assert bulk["arguments_template"] == {"scope_id": "MARINE", "family": "water_body"}
        assert not _country_water_lookup("GLOBAL", [hit])
        assert not _country_water_lookup("MARINE", [hit])
        assert not _country_water_lookup("CAN", [{**miss, "error": {"code": "as_of_before_coverage"}}])
    with patch("mapmover.routes.mcp._marine_point_routes", return_value=({"water_body"}, False)):
        assert _country_water_lookup("CAN", [miss])["water_lookup"]["arguments"]["water_kind"] == "named"
    with patch("mapmover.routes.mcp._marine_point_routes", return_value=(set(), True)):
        assert not _country_water_lookup("CAN", [hit])
