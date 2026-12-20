"""Exercise name projections and spatial selection without external storage."""
from copy import deepcopy

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely.geometry import box

from mapmover.foundation_helpers import load_reference_json
from mapmover.runtime import graph_name_lookup as lookup
from mapmover.runtime import selected_family_query as spatial
from mapmover.runtime import loc_id_resolution as resolver


def catalog_for(country, family):
    config = load_reference_json("selected_discovery.json")[country]
    spec = config["polygon_routes"][family]
    profile = {k: config[k] for k in ("release_id", "release_manifest_sha256")}
    profile.update(country_code=country, release_status="published", available_family_ids=[family])
    bank = dict(scope=country, family_id=family, bank_id=spec["bank_id"],
                geometry_sha256=spec["geometry_sha256"], bank_role="selected_source_editions_detail",
                source_release_ids=[spec["source_release_id"]], geometry_path="selected.parquet")
    edition = dict(scope_id=country, family_id=family, bank_id=spec["bank_id"], authority="Official",
                   source_release_id=spec["source_release_id"], edition_year=2026, publication_status="published")
    return dict(country_profiles=[profile], geometry_banks=[bank], family_edition_index=[edition])


@pytest.mark.parametrize("country,family,text,name,identity", [
    ("AUS", "local_government_area", "City of Sydney", "Sydney", "AUS-LGA-2026-17200"),
    ("AUS", "place_or_municipality", "Alice Springs suburb", "Alice Springs", "AUS-SAL-2026-70005"),
    ("BRA", "neighborhood_area", "Bairro Copacabana", "Copacabana", "BRA-NEIGHBORHOOD-3304557018"),
    ("FRA", "neighborhood_area", "Lyon 2e", "Lyon 2e Arrondissement", "FRA-84-69-1-123-ARM-69382"),
    ("FRA", "place_or_municipality", None, "Lyon", "FRA-HAB-example"),
])
def test_selected_polygon(tmp_path, monkeypatch, country, family, text, name, identity):
    catalog = catalog_for(country, family)
    spec = load_reference_json("selected_discovery.json")[country]["polygon_routes"][family]
    path = tmp_path / "selected.parquet"
    row = dict(loc_id=identity, source_release=spec["source_release"], geometry=box(0, 0, 1, 1).wkb,
               bbox_min_lon=0., bbox_min_lat=0., bbox_max_lon=1., bbox_max_lat=1.)
    row[spec["name_column"]] = name
    pq.write_table(pa.Table.from_pylist([row, dict(row, loc_id="old", source_release="old")]), path)
    monkeypatch.setattr(lookup.graph, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(spatial, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(spatial, "_selected_shape_path", lambda *args: path)
    route = spatial.selected_family_point_route(country, family)
    results = spatial.resolve_routed_family_points(route, family, [dict(lon=.5, lat=.5), dict(lon=2, lat=2)])
    match, = results[0]["matches"]
    assert (match["loc_id"], match["source_edition"], match["name"]) == (identity, spec["source_release_id"], name)
    assert not results[1]["matches"]
    with pytest.raises(ValueError, match="no dated"):
        spatial.resolve_routed_family_points(route, family, [], as_of="2015-01-01")
    if text:
        found = resolver.resolve_admin_text_to_loc_id(text, country_hint=country)
        assert found["deepest_resolved_loc_id"] == identity
        assert found["deepest_resolved_family"] == family
        assert not lookup.polygon_candidates(country, text, country + "-OTHER")
    for table, field in [("country_profiles", "release_manifest_sha256"), ("geometry_banks", "geometry_sha256"),
                         ("family_edition_index", "publication_status")]:
        changed = deepcopy(catalog)
        changed[table][0][field] = "changed"
        assert spatial._selected_polygon_route(changed, country, family) is None


def test_deep_names_use_only_selected_level(tmp_path, monkeypatch):
    catalog = catalog_for("BRA", "neighborhood_area")
    path = tmp_path / "deep.parquet"
    pq.write_table(pa.table({"loc_id": ["BRA-RJ-3304557-05-10", "BRA-unrelated"],
                             "admin_level": [4, 5], "name": ["Copacabana", "Copacabana"]}), path)
    shallow = tmp_path / "shallow.parquet"
    pq.write_table(pa.table({"loc_id": ["BRA-RJ"], "admin_level": [1], "name": ["Rio de Janeiro"]}), shallow)
    monkeypatch.setattr(lookup, "_SPINE_CACHE", {})
    monkeypatch.setattr(lookup, "_spine_source", lambda _: (
        str(shallow), lambda: lookup.queries.adopted_spine_names(shallow, 3), 3))
    monkeypatch.setattr(lookup.graph, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(lookup.graph, "reference_graph_roots", lambda: {"BRA": tmp_path})
    monkeypatch.setattr(lookup.graph, "published_partition_path", lambda root, name, digest: root / name)
    monkeypatch.setattr(lookup.queries, "partition_index_rows", lambda *args: [
        dict(family="admin_4", kind="admin_spine_query_layout", path=path.name, sha256="a"*64)])
    assert lookup.spine_candidates("BRA", "Copacabana")["match"]["loc_id"] == "BRA-RJ-3304557-05-10"
    assert lookup.spine_candidates("BRA", "Copacabana", levels=[3])["status"] == "not_found"
    catalog["country_profiles"][0]["release_id"] = "replaced"
    assert lookup.spine_candidates("BRA", "Copacabana", levels=[4])["status"] == "level_not_served"


def test_single_year_date_filter_does_not_imply_history():
    from mapmover.runtime.reference_exchange import administrative_temporal_coverage

    spec = load_reference_json("selected_discovery.json")["ITA"]
    profile = dict(country_code="ITA", release_manifest_sha256=spec["release_manifest_sha256"],
                   source_years_by_admin_level={"3": [2026]}, temporal_point_index=True)
    info = administrative_temporal_coverage(profile)
    assert info["dated_resolve_point_levels"] == [3]
    assert info["historical_editions_available"] is False
    assert "Only 2026" in info["coverage_note"]
    profile["source_years_by_admin_level"]["3"].append(2015)
    assert "coverage_note" not in administrative_temporal_coverage(profile)


def test_same_name_is_insufficient_to_group_geographies(monkeypatch):
    from shapely.geometry import Point
    from mapmover.runtime import related_place_records as records

    sources = {str(i): dict(bank_id=str(i), geometry_sha256=str(i), source_release=str(i), role=role)
               for i, role in enumerate(("current_area", "earlier_area", "point"))}
    rows = [dict(loc_id=k, family="place_or_municipality", name="Same", name_match_strength="exact",
                 source_vintage=k) for k in sources]
    catalog = {"geometry_banks": [dict(scope="TST", family_id="place_or_municipality", bank_id=k,
                                       geometry_sha256=k, geometry_path=k) for k in sources]}
    shapes = {"0": box(0, 0, 1, 1), "1": box(0, 0, 0.999, 1), "2": Point(.2, .3)}
    monkeypatch.setattr(records, "_selected_shape_path", lambda *args: args[-1]["bank_id"])
    monkeypatch.setattr(records, "_exact_shapes", lambda path, *args: {(path, path): shapes[path]})

    def grouped():
        return records.group_place_records(catalog, "TST", rows, sources)

    current, = grouped()
    assert current["loc_id"] == "0"
    assert {r["loc_id"] for r in current["related_records"]} == {"1", "2"}
    shapes.update({"1": box(0, 0, .8, 1), "2": Point(3, 3)})
    assert grouped() == rows
    shapes["1"] = shapes["0"]
    catalog["geometry_banks"][1]["geometry_sha256"] = "changed"
    assert grouped() == rows


def test_municipal_code_preserves_id_and_omits_only_virtual_parent():
    from mapmover.runtime.selected_discovery import present_admin_stack

    config = load_reference_json("selected_discovery.json")["DEU"]
    city = "DEU-09-1-62-NULL4-0000000"
    rows = [dict(loc_id="DEU-09-1-62", name="Munich", admin_level=3),
            dict(loc_id=city.rsplit("-", 1)[0], parent_id="DEU-09-1-62",
                 name="Unspecified Admin4 hierarchy", admin_level=4, identity_only=True),
            dict(loc_id=city, parent_id=city.rsplit("-", 1)[0], name="Munich", admin_level=5)]
    district, municipality = present_admin_stack(rows, config)
    assert municipality["municipality_code"] == "09162000"
    assert municipality["loc_id"] == city
    assert municipality["parent_id"] == district["loc_id"]
    assert municipality["source_parent_loc_id"] == rows[1]["loc_id"]


def test_short_name_cannot_silently_pick_a_settlement(monkeypatch):
    cities = {"Frankfurt am Main": "DEU-06-4-12-NULL4-0000000", "Frankfurt (Oder)": "DEU-12-NULL2-053-NULL4-0000000"}

    def lookup_name(country, name, **kwargs):
        if name not in cities:
            return {"status": "not_found"}
        return {"status": "matched", "match": dict(loc_id=cities[name], admin_level=5, name=name)}

    monkeypatch.setattr(resolver, "spine_candidates", lookup_name)
    monkeypatch.setattr(resolver, "place_candidates", lambda *args, **kwargs: {
        "status": "matched", "match": dict(loc_id="DEU-09-GN-TEST", family="place_or_municipality",
                                           name="Frankfurt", name_match_strength="exact")})
    result = resolver.resolve_admin_text_to_loc_id("Frankfurt", country_hint="DEU")
    assert not result.get("deepest_resolved_loc_id")
    assert {r["loc_id"] for r in result["candidates"]} == {*cities.values(), "DEU-09-GN-TEST"}


def test_planning_names_preserve_source_case():
    from mapmover.runtime.selected_discovery import present_admin_row

    config = load_reference_json("selected_discovery.json")["SGP"]
    row = dict(name="JURONG EAST", admin_level=2)
    present_admin_row(row, config)
    assert (row["name"], row["source_name"]) == ("Jurong East", "JURONG EAST")
