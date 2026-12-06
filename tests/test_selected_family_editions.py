from copy import deepcopy
from unittest.mock import patch

from mapmover.runtime import reference_exchange


def _catalog():
    release = "geometry/units/TST/releases/release_1/"
    profile = {
        "country_code": "TST", "release_id": "release_1",
        "release_version": "1.0.0", "release_status": "published",
        "reference_graph_manifest": release + "selected/graph/manifest.json",
    }
    bank = {
        "scope": "TST", "bank_id": "test_weather", "family_id": "weather_zone",
        "geometry_path": release + "selected/families/weather.parquet",
        "source_release_ids": ["source_2026"], "feature_count": 10,
    }
    edition = {
        "scope_id": "TST", "family_id": "weather_zone", "bank_id": "test_weather",
        "source_release_id": "source_2026", "edition_year": 2026,
        "source_product": "Weather zones", "source_reference_url": "https://example.test/source",
        "publication_status": "candidate",
    }
    return {
        "schema_version": "test", "country_profiles": [profile], "geometry_banks": [bank],
        "family_edition_index": [edition],
        "country_family_coverage": [{"country_code": "TST", "families": [
            {"family_id": "weather_zone", "coverage_status": "selected_detail"},
        ]}],
    }


def _detail(catalog):
    family_index = {"weather_zone": {
        "label": "Weather zones", "countries": [{"country_code": "TST"}], "scopes": [],
    }}
    with (
        patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog),
        patch.object(reference_exchange, "_public_catalog_records", side_effect=lambda data, key: data.get(key, [])),
        patch.object(reference_exchange, "_published_geometry_family_index", return_value=family_index),
        patch.object(reference_exchange, "_scope_spine_metadata", return_value={}),
        patch("mapmover.runtime.bridge_mcp.country_bridge_coverage", return_value={}),
    ):
        return reference_exchange.geography_detail(scope_id="TST", family_id="weather_zone", year=2026)["coverage"][0]


def test_selected_candidate_edition_is_reported_with_source_details():
    row = _detail(_catalog())
    assert row["edition_index_status"] == "available"
    assert row["edition_years"] == [2026]
    assert row["source_editions"][0]["source_product"] == "Weather zones"
    assert row["available_levels"] == []


def test_unselected_candidate_edition_is_not_reported():
    catalog = _catalog()
    wrong_release = deepcopy(catalog)
    wrong_release["family_edition_index"][0]["source_release_id"] = "unselected_2026"
    assert _detail(wrong_release)["source_editions"] == []
    wrong_bank = deepcopy(catalog)
    wrong_bank["geometry_banks"][0]["geometry_path"] = "geometry/units/TST/releases/older/selected/weather.parquet"
    assert _detail(wrong_bank)["source_editions"] == []
