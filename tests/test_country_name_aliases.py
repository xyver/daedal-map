import json
from pathlib import Path

from mapmover.name_standardizer import NameStandardizer
from mapmover import preprocessor_metadata
from mapmover.runtime import geography_reference
from mapmover.runtime import loc_id_resolution
from mapmover.runtime import reference_exchange


REFERENCE_ROOT = Path(__file__).resolve().parents[1] / "mapmover" / "reference"


def test_country_scope_does_not_collapse_regions_or_ambiguous_names(monkeypatch):
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: {
        "global_admin_baseline": [{"country_code": code, "label": name, "geometry_status": "available"}
                                  for code, name in [("GBR", "United Kingdom"), ("KOR", "Korea"), ("PRK", "North Korea")]]
    })
    for name in ("England", "Great Britain", "Britain", "Korea", "Svalbard"):
        assert loc_id_resolution.resolve_country_name(name) is None
        result = reference_exchange.resolve_reference(from_system="admin_boundary", iso3="GLOBAL", value=name)
        assert result["error"]["code"] == "reference_ambiguous"
        assert not result.get("resolved_loc_id")
    for name, expected in [("UK", "GBR"), ("South Korea", "KOR"), ("North Korea", "PRK")]:
        assert loc_id_resolution.resolve_country_name(name)["loc_id"] == expected


def test_country_name_aliases_are_reference_data_and_resolve_to_known_iso_names():
    aliases = json.loads((REFERENCE_ROOT / "country_aliases.json").read_text(encoding="utf-8"))
    iso_names = json.loads((REFERENCE_ROOT / "iso_codes.json").read_text(encoding="utf-8"))["iso3_to_name"]
    standardizer = NameStandardizer()
    standardizer._loaded = True
    standardizer._country_codes = dict(iso_names)
    standardizer._name_to_code = {
        standardizer._normalize_lookup_text(name): code for code, name in iso_names.items()
    }
    standardizer._add_reference_name_aliases(aliases)

    assert aliases["name_aliases"]
    for alias, canonical in aliases["name_aliases"].items():
        assert canonical in iso_names.values(), (alias, canonical)
        assert standardizer.get_country_code(alias) == next(
            code for code, name in iso_names.items() if name == canonical
        )


def test_global_country_baseline_is_used_by_the_runtime(monkeypatch):
    aliases = json.loads((REFERENCE_ROOT / "country_aliases.json").read_text(encoding="utf-8"))
    iso_names = json.loads((REFERENCE_ROOT / "iso_codes.json").read_text(encoding="utf-8"))["iso3_to_name"]
    rows = [
        {"country_code": code, "label": name, "geometry_status": "available"}
        for code, name in iso_names.items()
    ]
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: {
        "global_admin_baseline": rows,
    })

    for alias, canonical in aliases["name_aliases"].items():
        expected = next(code for code, name in iso_names.items() if name == canonical)
        assert loc_id_resolution.resolve_country_name(alias)["loc_id"] == expected


def test_global_country_editorial_article_forms_follow_exact_names(monkeypatch):
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: {
        "global_admin_baseline": [
            {"country_code": "BHS", "label": "Bahamas", "geometry_status": "available"},
            {"country_code": "GMB", "label": "The Gambia", "geometry_status": "available"},
        ],
    })
    assert loc_id_resolution.resolve_country_name("Bahamas (the)")["loc_id"] == "BHS"
    assert loc_id_resolution.resolve_country_name("The Bahamas")["loc_id"] == "BHS"
    assert loc_id_resolution.resolve_country_name("The Gambia")["method"] == "geometry_name_lookup"


def test_global_name_conversions_agree_and_report_selected_release_provenance(monkeypatch):
    from mapmover.routes.mcp import _geography_tool_result
    from mapmover.runtime import geography_source_credits

    fixtures = [
        ("SWZ", "Swaziland", "Swaziland", "Eswatini"),
        ("BRA", "Brazil", "Brasil", "Brazil"),
        ("BRA", "Brazil", "BRASIL", "Brazil"),
        ("CIV", "Cote d'Ivoire", "Ivory Coast", "Côte d'Ivoire"),
        ("COG", "Congo, Rep of the", "Republic of the Congo", "Congo"),
    ]
    catalog = {
        "global_admin_baseline": [
            {"country_code": code, "label": old_name, "geometry_status": "available"}
            for code, old_name, _, _ in fixtures
        ],
        "domain_profiles": [{
            "release_unit_id": "GLOBAL", "release_id": "selected-global", "release_version": "1.2.0",
            "package_license_summary": {"source_systems": ["Example publisher"], "licenses": ["CC BY 4.0"]},
        }],
    }
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(geography_source_credits, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(reference_exchange, "_catalog_crosswalks", lambda **_: [])
    requests = [{"from_system": "admin_boundary", "value": query, "iso3": "GLOBAL"}
                for _, _, query, _ in fixtures]
    single = [reference_exchange.convert_reference(**request) for request in requests]
    assert reference_exchange.convert_references_batch(requests) == single
    for raw, (code, _, _, name) in zip(single, fixtures):
        result = _geography_tool_result(raw)["structuredContent"]
        assert result["from"]["resolved_loc_id"] == code
        assert result["from"]["name"] == result["results"][0]["name"] == name
        assert result["source_license_summaries"][0]["scope_id"] == "GLOBAL"
        assert result["provenance"]["status"] == "reported"
        assert result["provenance"]["source_systems"] == ["Example publisher"]


def test_marine_water_body_conversion_uses_the_selected_spine(monkeypatch):
    node = {"loc_id": "MARINE-OCEAN-123", "name": "EXAMPLE SEA", "level": 3}
    monkeypatch.setattr(reference_exchange, "load_geometry_catalog", lambda: {
        "domain_profiles": [{"release_unit_id": "MARINE", "release_status": "approved_for_publication",
                             "spine_coverage": {"spine_family_id": "water_body", "graph_manifest_sha256": "selected",
                                                "nodes": [node]}}],
    })
    result = reference_exchange.resolve_reference(from_system="water_body", value="example sea", iso3="MARINE")
    assert result["resolved_loc_id"] == node["loc_id"]
    assert result["resolved_family"] == "water_body"


def test_shared_runtime_country_map_uses_the_reviewed_baseline(monkeypatch):
    aliases = json.loads((REFERENCE_ROOT / "country_aliases.json").read_text(encoding="utf-8"))
    iso_names = json.loads((REFERENCE_ROOT / "iso_codes.json").read_text(encoding="utf-8"))["iso3_to_name"]
    geography_reference._COUNTRY_NAME_TO_ISO3_CACHE = None
    monkeypatch.setattr(geography_reference, "load_iso_codes", lambda: {"iso3_to_name": iso_names})
    monkeypatch.setattr(
        geography_reference, "load_reference_json",
        lambda name: aliases if name == "country_aliases.json" else {},
    )
    resolved = geography_reference.load_country_name_to_iso3_map()
    for alias, canonical in aliases["name_aliases"].items():
        expected = next(code for code, name in iso_names.items() if name == canonical)
        assert resolved[alias.casefold()] == expected
    assert resolved["congo"] == "COG"


def test_global_group_shorthands_use_reviewed_conversion_memberships(monkeypatch):
    monkeypatch.setattr(preprocessor_metadata, "_REGION_ALIASES_CACHE", None)
    resolved = preprocessor_metadata.resolve_regions(
        "Compare Eastern Asian countries, G20 countries, and Sub-Saharan Africa."
    )
    assert [region["grouping"] for region in resolved] == ["East_Asia", "G20", "Sub_Saharan_Africa"]
    assert all(region["countries"] for region in resolved)


def test_historical_scope_requests_year_instead_of_modern_alias():
    from mapmover.runtime.loc_id_resolution import country_scope_guidance
    for name in ("USSR", "Soviet Union", "Yugoslavia", "Czechoslovakia", "East Germany",
                 "German Democratic Republic"):
        result = reference_exchange.convert_reference(from_system="admin_boundary", iso3="GLOBAL", value=name)
        assert result["error"]["code"] == "reference_ambiguous" and not result.get("loc_id")
        assert "year" in country_scope_guidance(name)


def test_country_aliases_have_unique_keys_and_safe_normalized_targets():
    def unique(pairs):
        obj = {}
        for key, value in pairs:
            assert key not in obj, f"Duplicate country reference key {key!r}"
            obj[key] = value
        return obj

    rules = json.loads((REFERENCE_ROOT / "country_aliases.json").read_text(encoding="utf-8"),
                       object_pairs_hook=unique)
    normalize = loc_id_resolution._country_key
    guidance = {normalize(key) for key in rules["scope_guidance"]}
    targets = {}
    for name, target in rules["name_aliases"].items():
        key = normalize(name)
        assert key and key not in guidance, f"Unusable or ambiguous alias {name!r}"
        assert targets.setdefault(key, target) == target, f"Conflicting country targets for {name!r}"


def test_global_codes_and_historical_labels_are_explicit(monkeypatch):
    from mapmover.runtime import geometry_catalog
    iso = json.loads((REFERENCE_ROOT / "iso_codes.json").read_text(encoding="utf-8"))
    names = iso["iso3_to_name"]
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {
        "global_admin_baseline": [dict(country_code=k, label=v, geometry_status="available")
                                  for k, v in names.items()]})

    def global_name(name):
        return reference_exchange.resolve_reference(from_system="admin_boundary", iso3="GLOBAL", value=name)

    for name, code in [("GB", "GBR"), ("DE", "DEU"), ("IN", "IND"), ("Republic of Kenya", "KEN"),
                       ("PRC", "CHN"), ("DPRK", "PRK"), ("People's Republic of China", "CHN"),
                       ("State of Palestine", "PSE"), ("St. Vincent & the Grenadines", "VCT"),
                       ("Congo (Kinshasa)", "COD"), ("Republic of Congo", "COG"), ("Gambia, The", "GMB")]:
        assert global_name(name)["resolved_loc_id"] == code
    for name, code in [("Czech Rep.", "CZE"), ("Rep. of Kenya", "KEN"), ("Republic of Georgia", "GEO"),
                       ("The Gambia", "GMB"), ("Bahamas (The)", "BHS"), ("The Philippines", "PHL"),
                       ("Côte d’Ivoire", "CIV"), ("São Tomé and Príncipe", "STP")]:
        assert global_name(name)["resolved_loc_id"] == code
    for name in ("Rep. of China", "The Congo", "South Vietnam", "GDR", "Somaliland"):
        assert global_name(name)["error"]["code"] == "reference_ambiguous"
    assert global_name("Wakanda")["error"]["code"] == "reference_not_found"
    assert "FIN" in global_name("Åland")["error"]["message"]
    assert not loc_id_resolution.resolve_country_name("IN")
    assert not global_name("in").get("resolved_loc_id")
    for name in ("Republic of China", "SA", "St Martin", "Netherlands Antilles", "ALA", "Scotland"):
        assert global_name(name)["error"]["code"] == "reference_ambiguous"
    for name, code in [("Siam", "THA"), ("Upper Volta", "BFA"), ("British Honduras", "BLZ")]:
        result = global_name(name)
        assert result["resolved_loc_id"] == code and "Historical" in result["scope_note"]
