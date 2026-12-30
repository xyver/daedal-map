import pytest
from mapmover.runtime import graph_name_lookup as g, loc_id_resolution as res
from mapmover.runtime import geography_relationships as rel, reference_graph as graph
from mapmover.queries import reference as q


def test_peer_ambiguity_and_parallel_names(monkeypatch):
    pairs = [("VA", "Virginia", "Richmond", "159", "760"), ("VA", "Virginia", "Fairfax", "059", "600"),
             ("VA", "Virginia", "Franklin", "067", "620"), ("VA", "Virginia", "Roanoke", "161", "770"),
             ("MD", "Maryland", "Baltimore", "005", "510")]
    values = [("USA-VA", 1, "Virginia"), ("USA-MD", 1, "Maryland")]
    for st, _, name, county, city in pairs:
        values.extend([(f"USA-{st}-{county}", 2, name + " County"), (f"USA-{st}-{city}", 2, name + " city")])
    values.extend([("CAN-NL-1001-519", 3, "St. John's"), ("CAN-ON-3552", 2, "Sudbury"),
                   ("CAN-ON-3553-005", 3, "Greater Sudbury / Grand Sudbury"),
                   ("CAN-ON-3502-025", 3, "The Nation / La Nation"),
                   ("CAN-AB-4810-039", 3, "Lloydminster (Part)"), ("CAN-SK-4717-029", 3, "Lloydminster (Part)")])
    rows = q._spine_name_table("SELECT * FROM (VALUES " + ",".join(["(?,?,?)"] * len(values)) +
                               ") AS t(loc_id,admin_level,name)", [x for triple in values for x in triple])
    rows = g._parallel_keys(rows, "CAN")
    monkeypatch.setattr(g, "spine_name_table", lambda country: (rows, 3, set()))
    monkeypatch.setattr(g, "translate_geometry_id_to_local_id", lambda key: key)
    monkeypatch.setattr(g, "get_parent_loc_id", lambda key: key.rpartition("-")[0])
    monkeypatch.setattr(res, "place_candidates", lambda *a, **kw: {"status": "not_found"})
    monkeypatch.setattr(res, "polygon_candidates", lambda *a, **kw: None)
    from mapmover.runtime import reference_exchange as exchange, detail_temporal_release as release
    def find(selected, label, *, as_of, levels):
        return [dict(loc_id=loc, name=n, admin_level=l, source_year=int(as_of[:4]))
                for loc, l, n in values if l in levels and n == label]
    monkeypatch.setattr(release, "find_admin_name", find)
    for name in ("Greater Sudbury", "Lloydminster", "The Nation", "St Johns"):
        matches = exchange._edition_alias_matches("CAN", {}, name, "2021-05-11", (0,1,2,3), None)
        assert len(matches) == (2 if name == "Lloydminster" else 1)
    for st, state, name, county, city in pairs:
        dated = exchange._edition_alias_matches("USA", {}, name, "2020-04-01", (2,), "USA-"+st)
        assert {r["loc_id"] for r in dated} == {f"USA-{st}-{county}", f"USA-{st}-{city}"}
        def lookup(text):
            return res.resolve_admin_text_to_loc_id(text + ", " + state, country_hint="USA", admin_level_hint=2)
        result = lookup(name)
        assert not result.get("deepest_resolved_loc_id")
        assert {r["loc_id"] for r in result["candidates"]} == {f"USA-{st}-{county}", f"USA-{st}-{city}"}
        assert {r["area_type"] for r in result["candidates"]} == {"independent city", "county"}
        assert lookup(name + " city")["deepest_resolved_loc_id"] == f"USA-{st}-{city}"
        assert lookup(name + " County")["deepest_resolved_loc_id"] == f"USA-{st}-{county}"
    def canadian(name, level=3):
        return res.resolve_admin_text_to_loc_id(name, country_hint="CAN", admin_level_hint=level)
    for name in ("Sudbury", "Greater Sudbury", "Grand Sudbury"):
        assert canadian(name)["deepest_resolved_loc_id"] == "CAN-ON-3553-005"
    assert canadian("Sudbury", 2)["deepest_resolved_loc_id"] == "CAN-ON-3552"
    assert canadian("The Nation")["deepest_resolved_loc_id"] == "CAN-ON-3502-025"
    assert canadian("St Johns")["deepest_resolved_loc_id"] == "CAN-NL-1001-519"
    assert canadian("Lloydminster")["candidate_count"] == 2


def test_indexed_miss_avoids_scan_and_lifecycle(monkeypatch):
    monkeypatch.setattr(graph, "reference_graph_available", lambda: True)
    monkeypatch.setattr(graph, "identity", lambda key: None)
    monkeypatch.setattr(graph, "identity_at", lambda *args, **kwargs: None)
    monkeypatch.setattr(graph, "indexed_public_alias_candidates", lambda ids: {key: [] for key in ids})
    monkeypatch.setattr(graph, "_table_source_for_roots", lambda *args: pytest.fail("full scan"))
    monkeypatch.setattr(graph, "lifecycle_info", lambda *args, **kw: pytest.fail("unresolved lifecycle"))
    assert graph.resolve_public_loc_id("CAN-XX")["status"] == "unchanged"
    assert rel._identity_state("CAN-XX", None)["lifecycle_status"] == "unversioned"
    def refuse(*args, **kwargs):
        pytest.fail("A confirmed miss must not load either lifecycle or spatial partitions")
    monkeypatch.setattr(rel, "_identity_state", refuse)
    monkeypatch.setattr(graph, "identity", lambda key: {"loc_id": key} if key == "CAN-ON" else None)
    for a, b in (("CAN-XX", "CAN-ON"), ("CAN-ON", "CAN-XX")):
        assert rel.compare_geographies(a, b)["error"]["code"] == "loc_id_not_found"
        pair = dict(left_loc_id=a, right_loc_id=b)
        assert rel.compare_geographies_batch([pair])[0]["error"]["code"] == "loc_id_not_found"


def test_direct_successor_is_temporal_evidence():
    old, new = "USA-SD-113", "USA-SD-102"
    def identity(key, when):
        return dict(loc_id=key, lifecycle_status="reference_graph_versioned", admin_level=2,
                    direct_successors=[dict(loc_id=new, relationship_type="superseded_by")] if key == old else [])
    for left, right, expected in ((old, new, "superseded_by"), (new, old, "succeeds")):
        result = rel.compare_geographies(left, right, identity_fetcher=identity,
            resolution_fetcher=lambda key: dict(ok=True, loc_id=key),
            graph_fetcher=lambda *args: pytest.fail("unnecessary spatial comparison"))
        assert result["temporal_relation"] == expected and not result["geometry_loaded"]


def test_official_count_uses_matching_year_and_level():
    from mapmover.runtime.census_comparisons import count_route
    sources = [dict(source_id=f"usa_census_decennial_pl_{level}_{year}", metric_ids=["value"])
               for level in ("county", "tract") for year in (2010, 2020)]
    for loc, level in (("USA-DE", "county"), ("USA-CA-037", "county"), ("USA-NY-061-002902", "tract")):
        assert count_route({"time": {"value": 2020}, "region_ids": [loc]}, sources) == (
            f"usa_census_decennial_pl_{level}_2020")
    assert not count_route({"time": {"value": 2024}}, sources)


def test_retired_county_remains_visible_beside_district_codes(monkeypatch):
    from mapmover.runtime import reference_identification as identification, reference_exchange
    codes = ["06037", "36061", "09001"]
    monkeypatch.setattr(reference_exchange, "list_reference_systems", lambda **kw: {"ok": True})
    monkeypatch.setattr(identification, "_admin_route_metadata_for_loc_ids", lambda ids: {
        key: {"loc_id": key, "admin_level": 2} for key in ids if key in {"USA-CA-037", "USA-NY-061"}})
    monkeypatch.setattr(graph, "administrative_events", lambda country: [
        dict(source_loc_id="USA-CT-001", relationship_type="statistical_crosswalk", last_observed=2021)])
    monkeypatch.setattr(identification, "_reference_graph_candidates", lambda *a, **kw: [
        identification._candidate(system="usa.census.2024.sldl.geoid", identifiers=codes,
            matches={key: ["USA-DISTRICT-"+key] for key in codes}, levels={key:"district" for key in codes},
            method="reference_graph_exact_alias", country_scope="USA")])
    result = identification.identify_reference_system(codes, country_scope="USA")
    assert result["status"] == "ambiguous" and not result["recommended_binding"]
    assert any(w["code"] == "historical_county_identifiers" for w in result["warnings"])
    assert "USA-CT-001" in str(result.get("candidate_groups") or result["candidates"])


def test_owner_bank_requires_unique_published_edition_and_provenance():
    from mapmover.runtime.detail_temporal_mcp import _selected_spine_bank
    prefix = "geometry/units/TST/releases/test/selected/"
    path = prefix + "serving_layout/deep/TST-AA.parquet"
    spec = {"path": prefix + "temporal"}
    profile = dict(country_code="TST", detail_temporal_release=spec, release_status="published",
                   release_id="test", sources_by_bank={path: {"4": ["survey"]}})
    bank = dict(bank_id="local", scope="TST", family_id="administrative", bank_role="selected_admin_spine",
                geometry_path=path, geometry_sha256="a"*64, publication_status="published", source_release_ids=["survey"])
    edition = dict(scope_id="TST", family_id="administrative", admin_level=4, edition_year=2021,
                   source_release_id="survey", bank_id="local", publication_status="published")
    catalog = dict(country_profiles=[profile], geometry_banks=[bank],
                   family_edition_index=[edition, dict(edition, bank_id="other")])
    row = dict(admin_level=4, source_year=2021, source_release="survey", source_owner="TST-AA",
               source_edition={"source_release_id": "test"}, source_package_manifest_sha256="b"*64,
               source_package_manifest=prefix+"temporal/packages/owner.json")
    def select(**changes):
        return _selected_spine_bank(catalog, "TST-AA-123", spec, dict(row, **changes), None)
    assert select() == "local"
    assert not select(source_owner="TST-BB")
    assert not select(source_year=2022)
    assert not select(source_release="other")
    assert not select(source_package_manifest_sha256=None)
    assert not select(source_edition={"source_release_id": "stale"})
    catalog["geometry_banks"].append(dict(bank, bank_id="duplicate"))
    assert not select()


def test_dated_alias_requires_historical_label_and_uses_historical_id(monkeypatch):
    from mapmover.runtime import reference_exchange as exchange, detail_temporal_release as release
    monkeypatch.setattr(g, "spine_candidates", lambda *a, **kw: dict(
        status="matched", match=dict(name="The Nation / La Nation", admin_level=3, loc_id="CAN-ON-current")))
    def find(selected, name, *, as_of, levels):
        assert levels == (3,) and name == "The Nation / La Nation"
        return [dict(loc_id="CAN-ON-old")] if as_of=="2021-05-11" else []
    monkeypatch.setattr(release, "find_admin_name", find)
    def lookup(when, owner):
        return exchange._edition_alias_matches("CAN", {}, "The Nation", when, (3,), owner)
    assert lookup("2021-05-11", "CAN-ON") == [{"loc_id":"CAN-ON-old"}]
    assert not lookup("2001-05-11", "CAN-ON")
    assert not lookup("2021-05-11", "CAN-QC")


def test_global_congo_and_turkey(monkeypatch):
    from mapmover.runtime import reference_exchange as exchange
    monkeypatch.setattr("mapmover.runtime.geometry_catalog.load_geometry_catalog", lambda: {
        "global_admin_baseline": [dict(country_code=k, label=v, geometry_status="available") for k,v in
                                  [("COD","Democratic Republic of the Congo"),("COG","Congo"),("TUR","Turkiye")]]})
    def lookup(name):
        return exchange.resolve_reference(from_system="admin_boundary", iso3="GLOBAL", value=name)
    assert lookup("Congo")["error"]["code"] == "reference_ambiguous"
    assert lookup("Republic of the Congo")["resolved_loc_id"] == "COG"
    assert lookup("DR Congo")["resolved_loc_id"] == "COD"
    assert lookup("Turkey")["resolved_loc_id"] == "TUR"


def test_shared_shallow_bank_requires_selected_file_and_edition(monkeypatch):
    from mapmover.runtime import detail_temporal_mcp as temporal

    prefix = "geometry/units/CAN/releases/test/selected/"
    path = prefix + "serving_layout/admin_0_3.parquet"
    spec = dict(path=prefix + "temporal", access_kind="owner_partitioned_temporal_routes")
    profile = dict(country_code="CAN", detail_temporal_release=spec, release_status="published",
                   release_id="test", sources_by_bank={path: {"1": ["survey"]}})
    bank = dict(bank_id="shallow", scope="CAN", family_id="administrative", bank_role="selected_admin_spine",
                geometry_path=path, geometry_sha256="a"*64, publication_status="published", source_release_ids=["survey"])
    edition = dict(scope_id="CAN", family_id="administrative", admin_level=1, edition_year=2026,
                   source_release_id="survey", bank_id="shallow", publication_status="published")
    catalog = dict(country_profiles=[profile], geometry_banks=[bank], family_edition_index=[edition])
    row = dict(loc_id="CAN-BC", admin_level=1, source_year=2026, source_release="survey", source_owner=None,
               source_edition={"source_release_id": "test"}, source_package_manifest_sha256="b"*64,
               source_package_manifest=prefix+"temporal/packages/admin.json")
    monkeypatch.setattr(temporal, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(temporal, "_read", lambda *args: (row, spec))
    def selected():
        return temporal.access_rows(["CAN-BC"])[0]["bank_id"]
    assert selected() == "shallow"
    for key, value in (("source_year", 2025), ("source_owner", "CAN-AB"),
                       ("source_package_manifest_sha256", None), ("source_release", "other"),
                       ("source_package_manifest", "unselected/manifest.json")):
        original = row[key]
        row[key] = value
        assert selected() is None
        row[key] = original
    catalog["geometry_banks"].append(dict(bank, bank_id="duplicate"))
    assert selected() is None
