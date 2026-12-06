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
