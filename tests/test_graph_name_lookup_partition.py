from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from mapmover.runtime import graph_name_lookup, reference_graph
from mapmover.queries import reference


def test_country_spellings_keep_published_types_and_scope(monkeypatch):
    from mapmover.runtime import loc_id_resolution as resolver, reference_exchange as exchange

    cases = [
        ("NPL", "Katmandu", "Kathmandu", 2, "NPL-G138925275B1624743257395-G279688334B75108943206003"),
        ("ITA", "Milan", "Milano", 3, "ITA-03-215-015146"),
        ("ITA", "Rome", "Roma", 3, "ITA-12-258-058091"),
        ("ITA", "Turin", "Torino", 3, "ITA-01-201-001272"),
        ("ITA", "Naples", "Napoli", 3, "ITA-15-263-063049"),
        ("ITA", "Florence", "Firenze", 3, "ITA-09-248-048017"),
        ("ITA", "Venice", "Venezia", 3, "ITA-05-227-027042"),
        ("ITA", "Leghorn", "Livorno", 3, "ITA-09-049-049009"),
        ("BRA", "Manaos", "Manaus", 2, "BRA-AM-1302603"),
        ("BRA", "BH", "Belo Horizonte", 2, "BRA-MG-3106200"),
        ("BRA", "Sampa", "São Paulo", 2, "BRA-SP-3550308"),
        ("BRA", "Rio", "Rio de Janeiro", 2, "BRA-RJ-3304557"),
        ("BRA", "Salvador da Bahia", "Salvador", 2, "BRA-BA-2927408"),
        ("ITA", "Genoa", "Genova", 3, "ITA-07-210-010025"),
        ("ITA", "Padua", "Padova", 3, "ITA-05-028-028060"),
        ("ITA", "Mantua", "Mantova", 3, "ITA-03-020-020030"),
        ("ITA", "Syracuse", "Siracusa", 3, "ITA-19-089-089017"),
        ("ITA", "Tuscany", "Toscana", 1, "ITA-09"),
        ("ITA", "Lombardy", "Lombardia", 1, "ITA-03"),
        ("ITA", "Sicily", "Sicilia", 1, "ITA-19"),
        ("ITA", "Sardinia", "Sardegna", 1, "ITA-20"),
        ("ITA", "Piedmont", "Piemonte", 1, "ITA-01"),
        ("ITA", "Apulia", "Puglia", 1, "ITA-16"),
        ("BRA", "Floripa", "Florian\u00f3polis", 2, "BRA-SC-4205407"),
        ("FRA", "Brittany", "Bretagne", 1, "FRA-53"),
        ("FRA", "Normandy", "Normandie", 1, "FRA-28"),
        ("FRA", "Corsica", "Corse", 1, "FRA-94"),
        ("AUS", "State of Victoria", "Victoria", 1, "AUS-VIC"),
        ("AUS", "State of Queensland", "Queensland", 1, "AUS-QLD"),
        ("AUS", "State of Tasmania", "Tasmania", 1, "AUS-TAS"),
        ("AUS", "State of New South Wales", "New South Wales", 1, "AUS-NSW"),
        ("SGP", "Northeast Region", "NORTH-EAST REGION", 1, "SGP-NER"),
        ("MEX", "Edomex", "México", 1, "MEX-15"),
    ]
    rows = [(loc, level, name) for _, _, name, level, loc in cases]
    rows += [("ITA-07-210", 2, "Genova"), ("ITA-12-258", 2, "Roma"), ("BRA-SP", 1, "São Paulo"), ("BRA-RJ", 1, "Rio de Janeiro"),
             ("GBR-E92000001", 1, "England"), ("FRA-84-69-1", 3, "Lyon"), ("AUS-TAS-601", 2, "Hobart")]
    rows += [("ITA-04-021", 2, "Bolzano/Bozen"), ("ITA-04-021-008", 3, "Bolzano/Bozen"),
             ("ITA-02", 1, "Valle d'Aosta/Vallée d'Aoste"), ("FIN-AL", 1, "Åland Islands"),
             ("POL-PM", 1, "Pomeranian Voivodeship"), ("POL-PM-GD", 2, "Gdańsk"),
             ("JPN-OK", 1, "Okinawa Prefecture"), ("JPN-OK-C", 2, "Okinawa"),
             ("JPN-NA", 1, "Nagasaki Prefecture"), ("JPN-NA-C", 2, "Nagasaki"),
             ("USA-MA", 1, "Massachusetts"), ("USA-OR", 1, "Oregon"), ("USA-PA", 1, "Pennsylvania"),
             ("USA-CO", 1, "Colorado"), ("USA-TN", 1, "Tennessee"), ("USA-FL", 1, "Florida"),
             ("USA-NH", 1, "New Hampshire"), ("USA-WV", 1, "West Virginia")]
    rows += [("CHN-GD", 1, "Guangzhou Province"), ("CHN-GD-GZ", 2, "Guangzhoushi"),
             ("CHN-GD-SZ", 2, "Shenzhenshi"), ("CHN-HB-SZ", 2, "Shenzhenxian"),
             ("JPN-OS", 1, "Osaka Prefecture"), ("JPN-OS-OS", 2, "Osaka"),
             ("UKR-KH", 1, "Kharkiv Oblast"), ("UKR-KH-KH", 2, "Kharkiv")]
    tables = {}
    for country in {loc[:3] for loc, _, _ in rows}:
        data = [r for r in rows if r[0].startswith(country)]
        tables[country] = reference._spine_name_table(
            "SELECT * FROM (VALUES " + ",".join(["(?,?,?)"] * len(data)) + ") AS t(loc_id,admin_level,name)",
            [v for r in data for v in r])
    monkeypatch.setattr(graph_name_lookup, "spine_name_table", lambda iso: (tables[iso], 3, set()))
    monkeypatch.setattr(graph_name_lookup, "translate_geometry_id_to_local_id", lambda key: key)
    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda _: None)
    monkeypatch.setattr(resolver, "place_candidates", lambda *a, **kw: {"status": "not_found"})
    monkeypatch.setattr("mapmover.runtime.admin_spine_query.layout_available", lambda _: False)

    def lookup(country, name, hint=None):
        return exchange.resolve_reference(from_system="admin_boundary", iso3=country, value=name, admin_level_hint=hint)

    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda key: key.rpartition("-")[0])
    shenzhen = lookup("CHN", "Shenzhen")
    assert shenzhen["resolved_loc_id"] == "CHN-GD-SZ"
    assert "Guangzhou Province" in shenzhen["scope_note"] and "CHN-GD" not in shenzhen["scope_note"]
    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda _: None)
    assert lookup("CHN", "Guangzhou")["resolved_loc_id"] == "CHN-GD-GZ"
    assert lookup("CHN", "Guangzhou Province")["resolved_loc_id"] == "CHN-GD"
    assert lookup("CHN", "Guangdong")["error"]["code"] == "needs_clarification"
    assert lookup("ITA", "South Tyrol")["resolved_loc_id"] == "ITA-04-021"
    assert lookup("ITA", "Aosta Valley")["resolved_loc_id"] == "ITA-02"
    assert lookup("FIN", "Aland")["resolved_loc_id"] == "FIN-AL"
    assert "Historical name" in lookup("POL", "Danzig")["scope_note"]
    for short, code in [("Mass.", "MA"), ("Ore.", "OR"), ("Penn.", "PA"), ("Colo.", "CO"),
                        ("Tenn.", "TN"), ("Fla.", "FL"), ("N. H.", "NH"), ("W.Va.", "WV")]:
        assert lookup("USA", short)["resolved_loc_id"] == "USA-" + code
    assert not lookup("USA", "Penn").get("resolved_loc_id")
    for iso, query in [("USA", "Midwest"), ("USA", "Long Island"), ("GBR", "Kent"),
                       ("GBR", "Highlands"), ("GBR", "Isle of Man")]:
        assert lookup(iso, query)["error"]["code"] == "needs_clarification"
    for country, name, qualifier in [
        ("JPN", "Osaka", "Prefecture"), ("JPN", "Okinawa", "Prefecture"),
        ("JPN", "Nagasaki", "Prefecture"), ("UKR", "Kharkiv", "Oblast")]:
        assert {r["admin_level"] for r in lookup(country, name)["candidates"]} == {1, 2}
        assert lookup(country, name, 2)["admin_level"] == "admin_2"
        assert lookup(country, f"{name} {qualifier}")["admin_level"] == "admin_1"
    for iso, alias, native, level, loc in cases:
        assert lookup(iso, alias, level)["resolved_loc_id"] == lookup(iso, native, level)["resolved_loc_id"] == loc
    for iso, alias in [("ITA", "Rome"), ("ITA", "Genoa"), ("BRA", "Rio")]:
        result = lookup(iso, alias)
        assert len(result["candidates"]) == 2 and not result.get("resolved_loc_id")
        assert len({row["admin_level_label"] for row in result["candidates"]}) == 2
    assert not lookup("FRA", "Brittany", 3).get("resolved_loc_id")
    assert not lookup("AUS", "State of Victoria", 2).get("resolved_loc_id")
    assert lookup("BRA", "Floripa")["resolved_loc_id"] == "BRA-SC-4205407"
    assert not lookup("BRA", "Floripa", 3).get("resolved_loc_id")
    assert lookup("FRA", "Lyons")["resolved_loc_id"] == "FRA-84-69-1"
    assert lookup("SGP", "Northeast Region")["resolved_loc_id"] == "SGP-NER"
    assert lookup("BRA", "Sampa")["resolved_loc_id"] == "BRA-SP-3550308"
    assert not lookup("BRA", "Sampa", 1).get("resolved_loc_id")
    assert not lookup("BRA", "Sampa State").get("resolved_loc_id")
    assert not lookup("MEX", "Rome").get("resolved_loc_id")
    assert lookup("GBR", "England")["admin_level_label"] == "Constituent country"
    assert lookup("FRA", "Lyon")["admin_level_label"] == "Arrondissement"
    note = lookup("FRA", "Lyon")["scope_note"]
    assert "Arrondissement" in note and "admin_level_hint" in note
    assert lookup("AUS", "Hobart")["admin_level_label"] == "Statistical area 4"
    assert lookup("FRA", "Lyon", 4)["error"]["code"] == "admin_level_unavailable"
    assert exchange._source_conversion_error(lookup("FRA", "Unknown"))["code"] == "reference_not_found"
    monkeypatch.setattr(graph_name_lookup, "spine_name_table", lambda iso: (tables[iso], 4, {4}))
    assert lookup("FRA", "Lyon", 4)["error"]["code"] == "release_names_missing"


def test_official_place_alias_can_include_an_admin_suffix(monkeypatch):
    from mapmover.runtime import loc_id_resolution

    name = "Example-Jefferson County"
    monkeypatch.setattr(loc_id_resolution, "spine_candidates", lambda *_, **__: {"status": "not_found"})
    monkeypatch.setattr(loc_id_resolution, "place_candidates", lambda *_, **__: {
        "status": "matched",
        "match": {"loc_id": "TST-PLACE-7", "family": "place_or_municipality",
                  "name": name, "name_match_strength": "exact"},
    })
    result = loc_id_resolution.resolve_admin_text_to_loc_id(name, country_hint="TST")
    assert result["deepest_resolved_loc_id"] == "TST-PLACE-7"
    from mapmover.runtime import reference_exchange
    note = reference_exchange.resolve_reference(from_system="admin_boundary", iso3="TST", value=name)["scope_note"]
    assert "Confirm the locality" in note and "TST-PLACE" not in note
    explicit = loc_id_resolution.resolve_admin_text_to_loc_id(name, country_hint="TST", admin_level_hint=2)
    assert not explicit["deepest_resolved_loc_id"]


def test_place_name_alias_partition_resolves_published_path():
    graph_name_lookup._place_alias_partitions.cache_clear()
    root = Path("geometry/units/TST/releases/tst/selected/reference_graph")
    row = {
        "family": "place_or_municipality",
        "path": "geometry/units/TST/releases/tst/selected/reference_graph/aliases.parquet",
        "sha256": "a" * 64,
    }
    expected = Path("published/aliases.parquet")
    with (
        patch.object(graph_name_lookup.queries, "partition_index_rows", return_value=[row]),
        patch.object(reference_graph, "_published_partition_path", return_value=expected) as resolve,
    ):
        assert graph_name_lookup._place_alias_partitions(str(root)) == ((expected, "place_or_municipality"),)
    resolve.assert_called_once_with(root, row["path"], row["sha256"])
    graph_name_lookup._place_alias_partitions.cache_clear()


def test_graph_local_admin_name_lookup_precedes_spine_bank(tmp_path, monkeypatch):
    lookup = tmp_path / "admin_name_lookup.parquet"
    pq.write_table(pa.Table.from_pylist([{
        "loc_id": "CAN-QC-001", "admin_level": 2, "name": "Québec",
    }]), lookup)
    root = tmp_path / "reference_graph"
    root.mkdir()
    manifest = {
        "admin_name_lookup": {"path": "admin_name_lookup.parquet"},
        "output_hashes": {"admin_name_lookup.parquet": "b" * 64},
    }
    monkeypatch.setattr(reference_graph, "reference_graph_roots", lambda: {"CAN": root})
    monkeypatch.setattr(reference_graph, "_graph_json", lambda _: manifest)
    monkeypatch.setattr(reference_graph, "published_partition_path", lambda *_: lookup)
    monkeypatch.setattr(graph_name_lookup, "layout_available", lambda _: False)
    graph_name_lookup._SPINE_CACHE.clear()
    result = graph_name_lookup.spine_candidates("CAN", "Quebec", levels=[2])
    assert result["status"] == "matched"
    assert result["match"]["loc_id"] == "CAN-QC-001"
    graph_name_lookup._SPINE_CACHE.clear()


def test_admin_aliases_extend_the_selected_spine_and_keep_its_canonical_labels(tmp_path):
    spine = tmp_path / "spine.parquet"
    aliases = tmp_path / "aliases.parquet"
    pq.write_table(pa.Table.from_pylist([
        {"loc_id": "TST-01", "admin_level": 1, "name": "Kyiv"},
        {"loc_id": "TST-02", "admin_level": 1, "name": "Lviv"},
    ]), spine)
    pq.write_table(pa.Table.from_pylist([
        {"loc_id": "TST-01", "admin_level": 1, "name": "Київ"},
        {"loc_id": "TST-03", "admin_level": 1, "name": "Unknown"},
    ]), aliases)

    names = reference.admin_name_lookup_names(aliases, 3, bank_path=spine)
    keyed = {row["k_plain"]: (row["loc_id"], row["name"]) for row in names.to_pylist()}
    assert keyed == {
        reference.name_match_keys("Київ")[0]: ("TST-01", "Kyiv"),
        "kyiv": ("TST-01", "Kyiv"),
        "lviv": ("TST-02", "Lviv"),
    }
    assert reference.name_match_keys("Київ")[0]
    assert reference.name_match_keys("東京")[0] == "東京"


def test_shared_place_alias_ranking_keeps_country_names_and_scope(tmp_path, monkeypatch):
    aliases = tmp_path / "names.parquet"
    rows = [
        {"loc_id": "USA-TN-PLACE-52006", "external_id": "Nashville-Davidson metropolitan government (balance)"},
        {"loc_id": "USA-MI-PLACE-52280", "external_id": "Mass City"},
        {"loc_id": "USA-TX-PLACE-00001", "external_id": "Ore City"},
        {"loc_id": "USA-XX-PLACE-00002", "external_id": "Highlands Village"},
        {"loc_id": "USA-MT-PLACE-01675", "external_id": "Anaconda-Deer Lodge County"},
        {"loc_id": "USA-GA-PLACE-54264", "external_id": "Nashville"},
        {"loc_id": "USA-HI-PLACE-71550", "external_id": "Urban Honolulu"},
        {"loc_id": "FRA-01-PLACE-020", "external_id": "Val-Rivière commune"},
        {"loc_id": "FRA-01-PLACE-021", "external_id": "Val-Rivière-Est"},
    ]
    pq.write_table(pa.Table.from_pylist([dict(row, alias_type="official_name", source_vintage="test_edition") for row in rows]), aliases)
    monkeypatch.setattr(reference_graph, "reference_graph_roots", lambda: {"USA": aliases.parent, "FRA": aliases.parent})
    monkeypatch.setattr(graph_name_lookup, "_place_alias_partitions", lambda _: ((aliases, "place_or_municipality"),))

    for short, full in [("Mass", "Mass City"), ("Ore", "Ore City"), ("Highlands", "Highlands Village")]:
        assert graph_name_lookup.place_candidates("USA", short)["status"] == "not_found"
        assert graph_name_lookup.place_candidates("USA", full)["match"]["name"] == full
    nashville = graph_name_lookup.place_candidates("USA", "Nashville", parent_loc_id="USA-TN")["match"]
    assert nashville["loc_id"] == "USA-TN-PLACE-52006"
    assert nashville["name"].endswith("(balance)")
    assert nashville["name_match_strength"] == "short_form"
    assert nashville["source_vintage"] == "test_edition"
    assert graph_name_lookup.place_candidates("USA", "Nashville")["match"]["loc_id"] == "USA-GA-PLACE-54264"
    assert graph_name_lookup.place_candidates("USA", "Honolulu")["match"]["name_match_strength"] == "qualified"
    anaconda = graph_name_lookup.place_candidates("USA", "Anaconda", parent_loc_id="USA-MT")["match"]
    assert anaconda["name"] == "Anaconda-Deer Lodge County"
    assert anaconda["name_match_strength"] == "short_form"
    france = graph_name_lookup.place_candidates("FRA", "Val-Riviere", parent_loc_id="FRA-01")["match"]
    assert france["loc_id"] == "FRA-01-PLACE-020"
    assert france["name"] == "Val-Rivière commune"


def test_abbreviated_place_prefix_matches_hyphenated_native_name():
    abbreviated = graph_name_lookup.name_keys("St-Étienne")["exact"]
    expanded = graph_name_lookup.name_keys("Saint-Étienne")["exact"]
    assert set(abbreviated) & set(expanded)


def test_coextensive_admin_names_require_equal_selected_polygons(monkeypatch):
    import pandas as pd
    from shapely.geometry import box
    from mapmover.queries import points

    rows = [{"loc_id": "TST-01-01", "admin_level": 2},
            {"loc_id": "TST-01-01-01", "admin_level": 3, "parent_loc_id": "TST-01-01"}]
    shapes = [box(0, 0, 1, 1).wkb, box(0, 0, 1, 1).wkb]
    monkeypatch.setattr(graph_name_lookup, "layout_available", lambda _: True)
    monkeypatch.setattr(graph_name_lookup, "layout_root", lambda _: Path("selected"))
    monkeypatch.setattr(points, "read_rows_by_ids", lambda *_, **__: pd.DataFrame({"geometry": shapes}))
    assert graph_name_lookup.coextensive_admin_name_pair("TST", rows) == tuple(rows)
    shapes[1] = box(0, 0, 2, 1).wkb
    assert graph_name_lookup.coextensive_admin_name_pair("TST", rows) is None
    shapes[1] = box(0, 0, 1, 1).wkb
    rows[1]["parent_loc_id"] = "TST-01"
    assert graph_name_lookup.coextensive_admin_name_pair("TST", rows) is None


def test_scoped_admin_forms_reuse_name_keys_without_changing_exact_precedence(monkeypatch):
    forms = graph_name_lookup.admin_variants
    assert forms("JPN", 1, "chiba prefecture") == ("chiba",)
    assert forms("THA", 1, "nong khai") == ("nong khai province",)
    assert forms("TUN", 2, "sfax") == ()
    assert forms("USA", 1, "sfax") == ()
    assert forms("JPN", 1, "prefecture") == ()
    keys = reference.plain_name_keys(["Rondônia", "Đà Nẵng", "Da Nang"])
    assert keys["Rondônia"] == "rondonia"
    assert keys["Đà Nẵng"] == keys["Da Nang"]
    rows = reference._spine_name_table(
        "SELECT * FROM (VALUES ('TUN-A',1,'Sfax Governorate'),('TUN-B',2,'Sfax')) "
        "AS t(loc_id,admin_level,name)", [])
    monkeypatch.setattr(graph_name_lookup, "spine_name_table", lambda _: (rows,2,set()))
    monkeypatch.setattr(graph_name_lookup, "translate_geometry_id_to_local_id", lambda key: key)
    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda _: None)
    lookup = graph_name_lookup.spine_candidates
    assert lookup("TUN", "Sfax")["match"]["loc_id"] == "TUN-B"
    assert lookup("TUN", "Sfax", levels=[1])["match"]["loc_id"] == "TUN-A"
    assert lookup("TUN", "Sfax Governorate", levels=[2])["status"] == "not_found"


def test_prefix_and_reversible_encoding_are_scoped(monkeypatch):
    forms = graph_name_lookup.admin_variants
    assert "lopar" in forms("HRV", 2, "opcina lopar")
    assert "shire of broome" in forms("AUS", 2, "broome")
    assert "lopar" not in forms("HRV", 1, "opcina lopar")
    assert "nova york" not in forms("BRA", 2, "york")
    name = "Regi\u00f3n de Atacama"
    broken = name.encode("utf8").decode("latin1")
    spelling = graph_name_lookup.admin_spelling
    assert spelling("CHL", 1, broken) == name
    assert spelling("CHL", 2, broken) == spelling("USA", 1, broken) == broken
    assert spelling("CHL", 1, name) == name
    table = reference._spine_name_table(
        "select 'CHL-G1' as loc_id, 1 as admin_level, ? as name", [broken])
    monkeypatch.setattr(graph_name_lookup, "_spine_source", lambda _: ("fixture",lambda: table,2))
    monkeypatch.setattr(graph_name_lookup, "_SPINE_CACHE", {})
    monkeypatch.setattr(graph_name_lookup, "translate_geometry_id_to_local_id", lambda key:key)
    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda _:None)
    result = graph_name_lookup.spine_candidates("CHL",name,levels=[1])
    assert result["match"]["name"] == broken
    assert result["match"]["loc_id"] == "CHL-G1"

def test_reconcile_written_parent_with_scope(monkeypatch):
    from mapmover.runtime import loc_id_resolution as resolver

    parents = {"north": "TST-N", "n": "TST-N", "northeast": "TST-NE"}
    def spine(country, name, **kwargs):
        parent = parents.get(name.lower())
        if parent and kwargs.get("levels") == [1]:
            return {"status": "matched", "strength": "exact",
                    "match": {"loc_id": parent, "admin_level": 1, "name": name}}
        return {"status": "not_found"}

    def places(country, name, *, parent_loc_id):
        if name == "Riverside" and parent_loc_id:
            return {"status": "matched", "match": {
                "loc_id": parent_loc_id + "-PLACE-7", "name": name, "family": "place_or_municipality",
            }}
        return {"status": "not_found"}

    monkeypatch.setattr(resolver, "spine_candidates", spine)
    monkeypatch.setattr(resolver, "place_candidates", places)
    monkeypatch.setattr("mapmover.runtime.admin_spine_query.layout_available", lambda _: False)
    monkeypatch.setattr(resolver, "resolve_country_name", lambda _: None)
    for name, hint, expected in [
        ("Riverside, North", "TST-N", "TST-N"),
        ("Riverside, N", "TST-N", "TST-N"),
        ("Riverside, North", "TST-N-001", "TST-N-001"),
        ("Riverside, North", "TST", "TST-N"),
    ]:
        result = resolver.resolve_admin_text_to_loc_id(name, country_hint=hint)
        assert result["query"] == name
        assert result["deepest_resolved_loc_id"] == expected + "-PLACE-7"
        assert result["parent_loc_id"] == expected
    conflict = resolver.resolve_admin_text_to_loc_id("Riverside, Northeast", country_hint="TST-N")
    assert conflict["error_code"] == "conflicting_parent_scope"
    assert not conflict["should_persist_deepest_loc_id"]
    unknown = resolver.resolve_admin_text_to_loc_id("Riverside, Unknown", country_hint="TST-N")
    assert not unknown.get("deepest_resolved_loc_id")


def test_scoped_place_aliases_resolve_through_selected_graph(monkeypatch):
    from mapmover.runtime import loc_id_resolution as resolver

    calls = []
    def places(country, name, *, parent_loc_id):
        calls.append((country, name, parent_loc_id))
        return {"status": "not_found"}

    monkeypatch.setattr(resolver, "spine_candidates", lambda *a, **kw: {"status": "not_found"})
    monkeypatch.setattr(resolver, "place_candidates", places)
    for query, hint, name, parent in [
        ("nyc", "USA", "New York City", "USA-NY"),
        ("N.Y.C.", "USA-NY", "New York City", "USA-NY"),
        ("The  Big Apple", "USA", "New York City", "USA-NY"),
        ("Philly", "USA", "Philadelphia city", "USA-PA"),
        ("L.A.", "USA", "Los Angeles city", "USA-CA"),
        ("LA", "USA", "LA", None),
        ("NYC", "USA-TX", "NYC", "USA-TX"),
        ("NYC", "CAN", "NYC", None),
        ("Brissie", "AUS", "Brisbane", None),
        ("Brissy", "AUS", "Brisbane", None),
        ("Melbs", "AUS", "Melbourne", None),
        ("Brissie", "ITA", "Brissie", None),
        ("NOLA", "USA-LA-071", "New Orleans city", "USA-LA-071"),
    ]:
        calls.clear()
        result = resolver.resolve_admin_text_to_loc_id(query, country_hint=hint)
        assert calls == [(hint[:3], name, parent)]
        assert not result.get("deepest_resolved_loc_id")
    for query, level in [("NYC County", None), ("NYC", 2)]:
        calls.clear()
        result = resolver.resolve_admin_text_to_loc_id(query, country_hint="USA", admin_level_hint=level)
        assert not result.get("deepest_resolved_loc_id")
        assert all(name != "New York City" for _, name, _ in calls)

def test_place_scope_uses_reviewed_anchor_for_national_ids(tmp_path, monkeypatch):
    aliases = tmp_path / "names.parquet"
    rows = [dict(loc_id=f"TST-LOC-{i}", external_id="Town", source_vintage="2021",
                 alias_type="official_name", anchor_loc_id=f"TST-0{i}-02") for i in (1, 2)]
    pq.write_table(pa.Table.from_pylist(rows), aliases)
    monkeypatch.setattr(reference_graph, "reference_graph_roots", lambda: {"TST": tmp_path})
    monkeypatch.setattr(graph_name_lookup, "_place_alias_partitions", lambda _: ((aliases, "place_or_municipality"),))
    monkeypatch.setattr(graph_name_lookup, "spine_name_table", lambda _: None)
    lookup = graph_name_lookup.place_candidates
    assert lookup("TST", "Town")["status"] == "ambiguous"
    for scope in ("TST-01", "TST-01-02"):
        hit = lookup("TST", "Town", parent_loc_id=scope)["match"]
        assert hit["loc_id"] == "TST-LOC-1"
        assert hit["anchor_loc_id"] == "TST-01-02"
    assert lookup("TST", "Town", parent_loc_id="TST-03")["status"] == "not_found"



def test_place_batch_one_read_and_same_answers(tmp_path, monkeypatch):
    names = ["Toronto", "Iqaluit", "Quebec", "Montreal", "Vancouver"]
    aliases = tmp_path / "names.parquet"
    pq.write_table(pa.Table.from_pylist([
        dict(loc_id=f"CAN-LOC-{i}", external_id=name, source_vintage="2021",
             alias_type="official_name", anchor_loc_id="CAN-ON") for i, name in enumerate(names)
    ]), aliases)
    monkeypatch.setattr(reference_graph, "reference_graph_roots", lambda: {"CAN": tmp_path})
    monkeypatch.setattr(graph_name_lookup, "_place_alias_partitions", lambda _: ((aliases, "place_or_municipality"),))
    monkeypatch.setattr(graph_name_lookup, "spine_name_table", lambda _: None)
    monkeypatch.setattr(reference_graph, "load_geometry_catalog", lambda: {})
    expected = [graph_name_lookup.place_candidates("CAN", name) for name in names]
    with patch.object(reference, "place_alias_batch", wraps=reference.place_alias_batch) as fn:
        with graph_name_lookup.name_batch(("CAN", name) for name in names):
            assert [graph_name_lookup.place_candidates("CAN", name) for name in names] == expected
        assert fn.call_count == 1


def test_split_municipality_preserves_both_parts(monkeypatch):
    table = reference._spine_name_table(
        "SELECT * FROM (VALUES (\'CAN-AB-1-1\',3,\'Lloydminster (Part)\'),"
        "(\'CAN-SK-2-2\',3,\'Lloydminster (Part)\'),(\'CAN-ON-3-3\',3,\'Akwesasne (Part) 59\')) "
        "AS t(loc_id,admin_level,name)", [])
    monkeypatch.setattr(graph_name_lookup, "_spine_source", lambda _: ("split-test", lambda: table, 3))
    monkeypatch.setattr(reference_graph, "load_geometry_catalog", lambda: {})
    monkeypatch.setattr(graph_name_lookup, "translate_geometry_id_to_local_id", lambda key: key)
    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda key: None)
    result = graph_name_lookup.spine_candidates("CAN", "Lloydminster")
    assert result["status"] == "ambiguous" and len(result["candidates"]) == 2
    assert graph_name_lookup.spine_candidates("CAN", "Akwesasne")["match"]["name"] == "Akwesasne (Part) 59"
    assert graph_name_lookup.spine_candidates("CAN", "Lloydminster", levels=[2])["status"] != "matched"


def test_traditional_state_abbreviations_use_published_state_names(monkeypatch):
    import json
    from mapmover.runtime import loc_id_resolution as resolver

    ref = Path(__file__).resolve().parents[1] / "mapmover" / "reference"
    states = json.loads((ref / "usa/usa_admin.json").read_text(encoding="utf8"))["state_abbreviations"]
    ids = {name: "USA-" + code for code, name in states.items() if len(code) == 2}
    rules = json.loads((ref / "admin_levels.json").read_text(encoding="utf8"))["_geography_name_aliases"]["USA"]
    abbreviations = {k: v["name"] for k, v in rules.items() if isinstance(v, dict) and v.get("require_period")}
    assert {"Mass.", "Ore.", "Penn.", "Colo.", "Tenn.", "Fla."} <= abbreviations.keys()
    table = reference._spine_name_table(
        "SELECT * FROM (VALUES " + ",".join(["(?,1,?)"] * len(ids)) + ") AS t(loc_id,admin_level,name)",
        [value for name, code in ids.items() for value in (code, name)])
    monkeypatch.setattr(graph_name_lookup, "spine_name_table", lambda *_: (table, 1, set()))
    monkeypatch.setattr(graph_name_lookup, "translate_geometry_id_to_local_id", lambda k: k)
    monkeypatch.setattr(graph_name_lookup, "get_parent_loc_id", lambda _: None)
    monkeypatch.setattr("mapmover.runtime.admin_spine_query.layout_available", lambda _: False)
    for short, name in abbreviations.items():
        result = resolver.resolve_admin_text_to_loc_id(short, country_hint="USA")
        assert result["deepest_resolved_loc_id"] == ids[name], short
