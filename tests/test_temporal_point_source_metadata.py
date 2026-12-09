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
