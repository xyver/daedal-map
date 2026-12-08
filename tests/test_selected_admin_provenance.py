from unittest.mock import patch
from mapmover.runtime.detail_temporal_routes import selected_admin_provenance


def test_selected_admin_provenance_requires_matching_catalog_release():
    release = {'unit': 'TST', 'release_id': 'r1'}
    catalog = {
        'country_profiles': [{'country_code': 'TST', 'release_id': 'r1', 'release_status': 'published'}],
        'geometry_banks': [{'scope': 'TST', 'family_id': 'administrative', 'bank_id': 'admin',
                            'geometry_path': 'geometry/units/TST/releases/r1/selected/admin.parquet'}],
        'family_edition_index': [
            {'scope_id': 'TST', 'family_id': 'administrative', 'admin_level': 2,
             'edition_year': 2026, 'bank_id': 'admin',
             'source_release_id': 'geometry/units/TST/releases/r1/source_partitions/2026/manifest.json',
             'source_product': 'Census county boundaries',
             'source_reference_url': 'https://example.test/census'},
        ],
    }
    with patch('mapmover.runtime.geometry_catalog.load_geometry_catalog', return_value=catalog):
        assert selected_admin_provenance(release) == {(2, 2026): ('Census county boundaries', 'https://example.test/census')}
        catalog['country_profiles'][0]['release_id'] = 'older'
        assert selected_admin_provenance(release) == {}


def test_conflicting_admin_provenance_is_not_reported():
    release = {'unit': 'TST', 'release_id': 'r1'}
    catalog = {
        'country_profiles': [{'country_code': 'TST', 'release_id': 'r1', 'release_status': 'published'}],
        'geometry_banks': [{'scope': 'TST', 'family_id': 'administrative', 'bank_id': 'admin',
                            'geometry_path': 'geometry/units/TST/releases/r1/selected/admin.parquet'}],
        'family_edition_index': [
            {'scope_id': 'TST', 'family_id': 'administrative', 'admin_level': 2,
             'edition_year': 2026, 'bank_id': 'admin',
             'source_release_id': 'geometry/units/TST/releases/r1/source_partitions/2026/manifest.json',
             'source_product': product,
             'source_reference_url': 'https://example.test/census'}
            for product in ('A', 'B')
        ],
    }
    with patch('mapmover.runtime.geometry_catalog.load_geometry_catalog', return_value=catalog):
        assert selected_admin_provenance(release) == {}


def test_lookup_citations_match_both_edition_endpoints():
    from mapmover.routes.mcp import _geography_tool_result
    from mapmover.runtime import geography_source_credits as credits

    def edition(scope, key, family, title):
        return {"scope_id": scope, "source_release_id": key, "family_id": family,
                "publication_status": "published", "source_licenses": [{
                    "source_product": title, "license": "Public Domain", "attribution": title,
                    "license_policy": {"policy_source": "build/catalog/internal.csv"},
                }]}

    catalog = {"family_edition_index": [
        edition("USA", "zcta", "postal_area", "ZIP source"),
        edition("CAN", "metro", "urban_or_metro_area", "Metro source"),
        edition("CAN", "zcta", "postal_area", "Wrong scope"),
        edition("CAN", "alternate", "urban_or_metro_area", "Unused edition"),
    ]}
    credits._catalog_sources.cache_clear()
    with patch.object(credits, "load_geometry_catalog", return_value=catalog):
        result = _geography_tool_result({"loc_id": "USA-ZCTA-80202", "family": "postal_area",
            "connections": [{"loc_id": "CAN-METRO-1", "direction": "outgoing",
                             "source_edition": "zcta", "target_edition": "metro"}]})["structuredContent"]
    credits._catalog_sources.cache_clear()
    assert {item["title"] for item in result["source_citations"]} == {"ZIP source", "Metro source"}
    assert result["provenance"]["licenses"] == ["Public Domain"]
    assert "build/catalog/internal.csv" not in str(result)
