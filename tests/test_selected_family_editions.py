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


def test_vintage_years_do_not_turn_overlaid_snapshots_into_effective_periods():
    catalog = _catalog()
    item = catalog["family_edition_index"][0]
    item.update(effective_start_year=2026, effective_end_year=None,
                effective_coverage_status="source_release_applicability_not_polygon_effective_date")
    catalog["family_edition_index"].append(item.copy())
    row = _detail(catalog)
    assert row["known_vintage_years"] == [2026]
    assert row["effective_year_ranges"] is None
    for edition in catalog["family_edition_index"]:
        edition["effective_coverage_status"] = "open_ended"
    assert len(_detail(catalog)["effective_year_ranges"]) == 1


def test_geometry_directory_uses_selected_admin_years_and_depths():
    catalog = _catalog()
    catalog["country_profiles"][0].update(source_years_by_admin_level={"0": [2006, 2008], "4": [2006]},
                                          temporal_point_index={"path": "shallow"}, temporal_deep_index={"path": "deep"})
    index = {"administrative": {"label": "Administrative", "countries": [{"country_code": "TST", "label": "Test"}]}}
    with (patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog),
          patch.object(reference_exchange, "_published_geometry_family_index", return_value=index),
          patch.object(reference_exchange, "_public_catalog_records", side_effect=lambda data, key: data.get(key, []))):
        country, = reference_exchange.geography_directory()["scopes"]
    assert country["release_version"] == "1.0.0"
    assert country["admin_temporal_coverage"]["source_years_by_admin_level"] == {"0": [2006, 2008], "4": [2006]}
    assert country["admin_temporal_coverage"]["dated_resolve_deep_point_levels"] == [4]


def test_adopted_spine_omits_placeholders_and_historical_banks(monkeypatch):
    from mapmover.runtime.snapshot_shape_counts import SNAPSHOTS
    pin, facts = next((k, v) for k, v in SNAPSHOTS.items() if v["scope"] == "FRA")
    banks = [dict(scope="FRA", family="admin_boundary", bank_role="adopted_country_spine",
                  bank_id=str(level), admin_level=level, representation_fingerprint=pin,
                  feature_count=count + int(level == 3)) for level, count in enumerate(facts["counts"])]
    banks.append(dict(scope="FRA", family="admin_1", bank_id="historical", feature_count=171))
    catalog = dict(schema_version="test", geometry_banks=banks)
    index = {"administrative": {"label": "Admin", "countries": [{"country_code": "FRA"}]}}
    monkeypatch.setattr(reference_exchange, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(reference_exchange, "_public_catalog_records", lambda data, key: data.get(key, []))
    monkeypatch.setattr(reference_exchange, "_published_geometry_family_index", lambda _: index)
    with patch("mapmover.runtime.bridge_mcp.country_bridge_coverage", return_value={}):
        def detail():
            return reference_exchange.geography_detail(scope_id="FRA", family_id="administrative")["coverage"][0]
        assert detail()["selected_shape_count"] == 35328
        assert detail()["selected_geometry_bank_count"] == 5
        banks[0]["representation_fingerprint"] = "different"
        assert detail()["selected_shape_count"] is None


def test_unknown_scope_offers_catalog_choices_without_substituting_geography():
    index = {
        "administrative": {"countries": [{"country_code": "TST"}], "scopes": ["GLOBAL"]},
        "weather_zone": {"countries": [{"country_code": "TST"}], "scopes": []},
    }
    with (
        patch.object(reference_exchange, "load_geometry_catalog", return_value=_catalog()),
        patch.object(reference_exchange, "_published_geometry_family_index", return_value=index),
    ):
        result = reference_exchange.geography_detail(scope_id="XXX")
        assert not result["ok"]
        error = result["error"]
        assert error["code"] == "scope_not_found"
        assert error["details"]["available_scopes"] == ["GLOBAL", "TST"]
        assert "get_geography(scope_id='GLOBAL')" in error["retry_hint"]
        overlay = reference_exchange.geography_detail(scope_id="XXX", family_id="weather_zone")
        assert "get_catalog" in overlay["error"]["retry_hint"]
        assert "GLOBAL" not in overlay["error"]["retry_hint"]
        index["administrative"]["scopes"] = []
        local = reference_exchange.geography_detail(scope_id="XXX")
        assert "GLOBAL" not in local["error"]["retry_hint"]


def test_scope_discovery_flags_independent_layer_editions(monkeypatch):
    catalog = _catalog()
    catalog["country_profiles"][0]["release_status"] = "approved_for_publication"
    catalog["family_edition_index"].append({
        "scope_id": "TST", "family_id": "urban_or_metro_area",
        "edition_year": 2020, "publication_status": "published",
    })
    family_index = {
        "weather_zone": {"label": "Weather zones", "countries": [{"country_code": "TST"}]},
        "urban_or_metro_area": {"label": "Urban areas", "countries": [{"country_code": "TST"}]},
    }
    monkeypatch.setattr(reference_exchange, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(reference_exchange, "_public_catalog_records", lambda data, key: data.get(key, []))
    monkeypatch.setattr(reference_exchange, "_published_geometry_family_index", lambda _: family_index)
    monkeypatch.setattr(reference_exchange, "_scope_spine_metadata", lambda *args: {})
    monkeypatch.setattr("mapmover.runtime.bridge_mcp.country_bridge_coverage", lambda _: {})
    result = reference_exchange.geography_detail(scope_id="TST", year=2026)
    assert result["release_notes_url"] == "https://www.daedalmap.com/geometry/TST/changelog"
    assert result["country_history_url"] == "https://www.daedalmap.com/geometry/TST/history"
    assert result["mixed_layer_edition_years"] == [2020, 2026]
    assert "different source edition years" in result["layer_edition_note"]
    result = reference_exchange.geography_detail(scope_id="TST", family_id="weather_zone", year=2026)
    assert "layer_edition_note" not in result


def test_usfs_point_coverage_labels_a_match_and_explains_a_miss(monkeypatch, tmp_path):
    from mapmover.runtime import family_point_resolution as points, selected_family_query

    family = "protected_area"
    bank = "usa_protected_area_selected_detail"
    catalog = {
        "runtime_query_layouts": {"family_bounds": {"USA": {family: {"bank_id": bank}}}},
        "family_edition_index": [{
            "scope_id": "USA", "family_id": family, "bank_id": bank,
            "publication_status": "published", "edition_basis": "source_release_applicability",
            "edition_year": 2026, "source_release_id": "usfs_2026",
            "source_product": "Original Proclaimed National Forests and National Grasslands",
            "authority": "USDA Forest Service Enterprise Data Warehouse",
            "source_reference_url": "https://example.test/usfs",
        }],
    }
    monkeypatch.setattr(points, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(points, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(points, "country_capability_record", lambda *_: {"available_family_ids": [family]})
    monkeypatch.setattr(points, "family_artifacts", lambda *_: {})
    monkeypatch.setattr(selected_family_query, "selected_family_point_route", lambda *_: None)
    monkeypatch.setattr(selected_family_query, "selected_family_paths", lambda *_: (tmp_path / "index", tmp_path / "shapes"))
    monkeypatch.setattr(selected_family_query, "resolve_selected_family_points", lambda *_args, **_kwargs: [
        {"family": family, "status": "matched", "matches": [{"name": "Arapaho National Forest"}]},
        {"family": family, "status": "no_point_overlap", "matches": []},
    ])
    matched, missed = points.resolve_family_points("USA", [family], [{}, {}])
    assert matched[family]["label"] == "USFS proclaimed national forests and grasslands"
    assert matched[family]["source_reference_url"] == "https://example.test/usfs"
    assert "warnings" not in matched[family]
    assert missed[family]["coverage_complete"] is False
    assert missed[family]["warnings"][0]["code"] == "limited_protected_area_coverage"

    _, other_scope = points.resolve_family_points("CAN", [family], [{}, {}])
    assert "warnings" not in other_scope[family]
    assert "label" not in other_scope[family]


def test_overlap_uses_selected_counterpart_name_with_edition_provenance(monkeypatch):
    from mapmover.runtime import loc_id_graph_info

    target = "USA-CT-110"
    calls = []

    def graph_identities(ids, **kwargs):
        calls.append(ids)
        assert kwargs["require_route"] is True
        return [{"loc_id": target, "name": "Capitol Planning Region", "source_vintage": "2026",
                 "geometry_bank": "current-bank", "admin_level": 2}]

    monkeypatch.setattr(loc_id_graph_info, "identities", graph_identities)
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.geometry_bank_lineage",
                        lambda reference: {"bank_id": reference})
    historic = {"loc_id": target, "direction": "outgoing", "target_edition": "2022",
                "relationship_id": "edge-2022", "overlap_evidence": {"intersection_area": 10}}
    current = {**historic, "target_edition": "2026", "relationship_id": "edge-2026"}
    loc_id_graph_info._attach_overlap_identity_metadata([historic, current])
    assert calls == [[target]]
    assert historic["name"] == "Capitol Planning Region"
    assert historic["name_basis"] == "selected_graph_identity"
    assert "bank_id" not in historic
    assert current["bank_id"] == "current-bank"
    assert current["admin_level"] == 2
