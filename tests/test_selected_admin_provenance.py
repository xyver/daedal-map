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


def test_graph_citations_join_the_declared_admin_edition_and_overlap_bank():
    from mapmover.runtime import geography_source_credits as credits

    def license_for(source):
        return {"source_system": source, "source_product": f"{source} boundaries", "license": "Public Domain"}

    banks = [{"bank_id": "admin-2025", "source_release_id": "census_2025",
              "source_licenses": [license_for("Census office")]},
             {"bank_id": "town-snapshot", "source_licenses": [license_for("Town authority")]},
             {"bank_id": "regional-snapshot", "source_licenses": [license_for("Regional authority")]}]
    editions = [{"scope_id": "TST", "family_id": "administrative", "admin_level": 2,
                 "edition_year": 2025, "bank_id": "admin-2025", "source_release_id": "retained-series"}]
    editions.extend({"scope_id": "TST", "family_id": "electoral_district", "bank_id": bank["bank_id"],
                     "source_release_id": "shared_snapshot"} for bank in banks[1:])
    catalog = {"geometry_banks": banks, "family_edition_index": [
        {**row, "publication_status": "published"} for row in editions]}
    payload = {"loc_id": "TST-COUNTY", "family": "administrative", "admin_level": 2,
               "source_vintage": "census_2025", "connections": [{"loc_id": "TST-TOWN", "direction": "incoming",
                   "relationship_id": "overlap", "source_edition": "shared_snapshot", "target_edition": "census_2025",
                   "bank_id": "town-snapshot"}]}
    credits._catalog_sources.cache_clear()
    try:
        with patch.object(credits, "load_geometry_catalog", return_value=catalog):
            rows = credits.geography_source_citations(payload)
    finally:
        credits._catalog_sources.cache_clear()
    assert {row["source_system"] for row in rows} == {"Census office", "Town authority"}
    assert rows[0]["source_year"] == 2025
    assert rows[1]["citation_scope"] == "selected_geometry_bank"


def test_overlap_bank_binding_checks_the_connected_source_edition():
    from mapmover.runtime.loc_id_graph_info import _attach_overlap_identity_metadata

    connection = {"loc_id": "TST-REGION", "direction": "incoming", "target_edition": "admin_2025",
                  "relationship_id": "edge", "overlap_evidence": {"intersection_area": 1}}
    current = {**connection, "source_edition": "region_2024"}
    older = {**connection, "source_edition": "region_2022"}
    rows = [{"loc_id": "TST-REGION", "source_vintage": "region_2024", "geometry_bank": "selected/regions.parquet",
             "name": "Selected Region", "admin_level": 1}]
    with (patch("mapmover.runtime.loc_id_graph_info.identities", return_value=rows) as lookup,
          patch("mapmover.runtime.geometry_catalog.geometry_bank_lineage", return_value={"bank_id": "region-2024"})):
        _attach_overlap_identity_metadata([current, older])
    lookup.assert_called_once_with(["TST-REGION"], require_route=True)
    assert current["bank_id"] == "region-2024"
    assert current["name"] == "Selected Region" and current["admin_level"] == 1
    assert older["name"] == "Selected Region" and older["name_basis"] == "selected_graph_identity"
    assert "admin_level" not in older
    assert "bank_id" not in older


def test_admin_citations_use_returned_editions_from_a_multi_year_bank(monkeypatch):
    from mapmover.runtime import geography_source_credits as credits

    def source(year):
        url = f"https://example.test/census/{year}"
        return {"source_system": "Census office", "source_product": "Administrative boundaries",
                "source_vintage": str(year), "source_url": url, "citation_url": url,
                "license": "Public Domain", "attribution": f"Repackaged from edition {year}"}

    catalog = {
        "geometry_banks": [{"bank_id": "regional", "source_rights": {"attribution": "Credit the Census office"},
                            "source_licenses": [source(year) for year in (2020, 2022, 2026)]}],
        "family_edition_index": [
            {"scope_id": "TST", "family_id": "administrative", "bank_id": "regional",
             "authority": "Census office", "admin_level": level, "edition_year": year,
             "source_reference_url": source(year)["source_url"], "publication_status": "published"}
            for level, year in ((4, 2022), (5, 2020), (5, 2026))
        ],
    }
    payload = {"stack": [
        {"loc_id": "TST-REGION-4", "admin_level": 4, "source_year": 2022},
        {"loc_id": "TST-REGION-5", "admin_level": 5, "source_edition": {"source_year": 2020}},
        {"loc_id": "TST-REGION", "family": "administrative"},
    ]}
    credits._catalog_sources.cache_clear()
    monkeypatch.setattr(credits, "load_geometry_catalog", lambda: catalog)
    try:
        actual = credits.geography_source_citations(payload)
    finally:
        credits._catalog_sources.cache_clear()
    assert [(row["source_year"], row["citation_url"], row["attribution"]) for row in actual] == [
        (year, source(year)["citation_url"], source(year)["attribution"]) for year in (2020, 2022)
    ]


def test_domain_release_licence_summary_is_exposed_without_inventing_identity_citation():
    from mapmover.routes.mcp import _geography_tool_result
    from mapmover.runtime import geography_source_credits as credits

    catalog = {"domain_profiles": [{
        "release_unit_id": "MARINE", "release_id": "marine-r1", "release_version": "1.1.0",
        "package_license_summary": {
            "source_systems": ["BODC / Marine Regions"],
            "licenses": [{"label": "CC BY 4.0", "url": "https://example.test/license"}],
            "redistribution": "allowed", "attribution_required": True,
            "share_alike_present": False, "complete_source_details": "geometry.json",
        },
    }]}
    credits._catalog_sources.cache_clear()
    with patch.object(credits, "load_geometry_catalog", return_value=catalog):
        result = _geography_tool_result({"loc_id": "MARINE-MRZ-EXAMPLE", "family": "maritime_zone"})[
            "structuredContent"
        ]
    assert "source_citations" not in result
    assert result["source_license_summaries"] == [{
        "scope_id": "MARINE", "release_id": "marine-r1", "release_version": "1.1.0",
        "source_systems": ["BODC / Marine Regions"],
        "licenses": [{"label": "CC BY 4.0", "url": "https://example.test/license"}],
        "redistribution": "allowed", "attribution_required": True,
        "share_alike_present": False, "source_detail_location": "geometry.json",
        "citation_scope": "selected_release_summary_not_per_identity",
    }]


def test_global_route_with_country_loc_id_reports_global_release_summary():
    from mapmover.runtime import geography_source_credits as credits

    catalog = {"domain_profiles": [{
        "release_unit_id": "GLOBAL", "release_id": "global-r1",
        "package_license_summary": {"source_systems": ["Global publisher"]},
    }]}
    with patch.object(credits, "load_geometry_catalog", return_value=catalog):
        summaries = credits.geography_source_license_summaries({
            "results": [{"loc_id": "CAN-G123", "query_layout": "global_admin0_2_point"}],
        })
        failed = credits.geography_source_license_summaries({
            "scope_id": "GLOBAL", "error": {"code": "no_point_overlap"},
        })
    assert [row["release_id"] for row in summaries] == ["global-r1"]
    assert failed == []


def test_global_fallback_comparison_reports_global_release_summary():
    from mapmover.runtime import geography_source_credits as credits

    catalog = {"domain_profiles": [{
        "release_unit_id": "GLOBAL", "release_id": "global-r1",
        "package_license_summary": {"source_systems": ["Global publisher"]},
    }]}
    with patch.object(credits, "load_geometry_catalog", return_value=catalog):
        summaries = credits.geography_source_license_summaries({
            "left": {"loc_id": "CAN-G123", "graph_scope": "global",
                     "reference_route": "global_fallback"},
            "right": {"loc_id": "CAN-AB"},
        })
    assert [row["release_id"] for row in summaries] == ["global-r1"]


def test_selected_admin_policy_credits_and_shared_canadian_file():
    from mapmover.runtime import geography_source_credits as credits
    from mapmover.routes.mcp import _geography_tool_result

    policy = {"resolution_status": "resolved", "licenses": ["Reviewed"],
              "license_evidence": [{"license": "Reviewed", "source_url": "https://example.test/terms"}],
              "attribution": {"text": "Credit the publisher"}}
    bank = {"scope": "CAN", "family_id": "administrative", "bank_id": "a", "material_policy": policy}
    editions = [{"scope_id": "CAN", "bank_id": "a", "family_id": "administrative",
                 "authority": "Statistics Canada", "source_product": title + " Boundary File",
                 "publication_status": "published", "edition_year": 2021, "admin_level": i,
                 "source_reference_url": "https://example.test/lpr_000a21a_e.zip"}
                for i, title in enumerate(["country", "province_territory"])]
    catalog = {"geometry_banks": [bank], "family_edition_index": editions}
    payload = {"stack": [{"loc_id": code, "admin_level": i, "source_year": 2021}
                         for i, code in enumerate(["CAN", "CAN-ON"])]}
    credits._catalog_sources.cache_clear()
    try:
        with patch.object(credits, "load_geometry_catalog", return_value=catalog):
            result = _geography_tool_result(payload)["structuredContent"]
    finally:
        credits._catalog_sources.cache_clear()
    citation, = result["source_citations"]
    assert citation["title"] == "Boundary File for Provinces and Territories"
    assert citation["admin_levels"] == [0, 1]
    assert citation["license_url"] == "https://example.test/terms"
    assert citation["attribution"] == "Credit the publisher"
    assert result["provenance"]["licenses"] == ["Reviewed"]
    assert credits._admin_policy_credit(bank, "FRA") == {}
    policy["licenses"].append("Different")
    assert credits._admin_policy_credit(bank, "CAN") == {}


def test_annual_source_requires_selected_release_and_bank_membership():
    release = {"unit": "MEX", "release_id": "annual"}
    edition = {"scope_id": "MEX", "admin_level": 2, "edition_year": 2025,
               "selected_release_id": "annual", "source_release_id": "inegi_2025",
               "family_id": "administrative", "publication_status": "published", "bank_id": "a",
               "source_product": "Marco 2025", "source_reference_url": "https://example.test/2025"}
    catalog = {"country_profiles": [{"country_code": "MEX", "release_id": "annual", "release_status": "published"}],
               "geometry_banks": [{"bank_id": "a", "family_id": "administrative", "scope": "MEX",
                                   "source_release_ids": ["inegi_2025"],
                                   "geometry_path": "geometry/units/MEX/releases/annual/selected/admin.parquet"}],
               "family_edition_index": [edition]}
    assert selected_admin_provenance(release, catalog) == {(2, 2025): ("Marco 2025", "https://example.test/2025")}
    for field in ("selected_release_id", "source_release_id", "bank_id", "publication_status"):
        with patch.dict(edition, {field: "other"}):
            assert selected_admin_provenance(release, catalog) == {}


def test_country_hash_requires_exact_shallow_output():
    from mapmover.runtime.selected_country_hashes import selected_country_hash
    output = dict(path="admin_0_3.parquet", sha256="b"*64, country_hash="a"*64, country_loc_id="XYZ")
    assert selected_country_hash("XYZ", {"outputs": [output]}) == "a"*64
    assert selected_country_hash("ABC", {"outputs": [output]}) is None
    assert selected_country_hash("XYZ", {"outputs": [output, output]}) is None
    assert selected_country_hash("XYZ", {"outputs": [dict(output, sha256="bad")]}) is None
    assert selected_country_hash("XYZ", {"outputs": [dict(output, country_hash=None)]}) is None


def test_runtime_renders_selected_counts_even_with_frozen_summary():
    from mapmover.runtime.geometry_catalog import geometry_capability_summary

    frozen = {"public_claim": "old text", "custom": True, "global_baseline": {"extra": 7}}
    catalog = {"capability_summary": frozen, "global_admin_baseline": [
        {"country_code": "AAA", "max_admin_level": 1},
        {"country_code": "BBB", "geometry_status": "deferred_historical_geometry"},
    ], "domain_profiles": [{"release_unit_id": "GLOBAL", "spine_coverage": {
        "admin_hierarchy_levels": [{"admin_level": 0, "node_count": 1}]}}]}
    result = geometry_capability_summary(catalog)
    assert "1 GLOBAL Admin 0" in result["public_claim"] and "2 reference identifiers" in result["public_claim"]
    assert result["custom"] and result["global_baseline"]["extra"] == 7
    assert result["global_baseline"]["geographic_entity_count"] == 2
    assert frozen["public_claim"] == "old text"
    assert geometry_capability_summary({"capability_summary": frozen}) == frozen
