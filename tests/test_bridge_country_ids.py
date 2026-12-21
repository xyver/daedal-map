"""Exercise both loc_id forms through compact identity bridges without bundled aliases."""
import hashlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mapmover.runtime import external_reference_adapters as api
from mapmover.runtime import geometry_catalog, reference_exchange as exchange


CO = "USA-G166186276B35012827062242"
DEN = CO + "-G252423323B36183009250393"
CT = "USA-G166186276B83663796884405"
HARTFORD = CT + "-G252423323B68232654856936"
GERS = "7098e004-89dd-4238-99e8-7a268be80ff1"
DEN_GERS = "864f052c-1e34-44f9-a31a-1da96b791688"


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    def artifact(path, rows):
        dest = tmp_path / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), dest)
        return dict(path=path, sha256=hashlib.sha256(dest.read_bytes()).hexdigest())

    lookup = artifact("geometry/runtime/global_admin0_2_point/test/preferred_lookup.parquet", [
        dict(baseline_loc_id=b, preferred_loc_id=p) for b, p in [
            (CO, "USA-CO"), (DEN, "USA-CO-031"), ("USA-G1", "USA-X"), ("USA-G1", "USA-Y"),
            (CT, "USA-CT"), (HARTFORD, "USA-CT-003"),
            ("CAN-G2", "USA-Z"), ("USA-G3", "USA-Q"), ("USA-G4", "USA-Q"),
        ]
    ])
    layout = dict(layout_id="global_admin0_2_point_query_v1", representation="full", preferred_lookup=lookup)
    bridges = []
    for system, column, values in (("wikidata", "qid", ["Q1261", "Q16554"]),
                                   ("overture_gers", "gers_division_id", [GERS, DEN_GERS])):
        rows = [dict(loc_id=loc, iso3="USA", spine_vintage="global", edition="current",
                     relationship_type="overlaps" if ext == DEN_GERS else "equivalent_identity",
                     is_primary=ext != DEN_GERS, **{column: ext}) for loc, ext in zip([CO, DEN], values)]
        bridges.append(dict(external_system=system, external_release="current", status="published",
                            publication=dict(state="published", hosted_publication_cleared=True),
                            runtime_layout="compact_parquet", runtime_artifact=artifact(system + ".parquet", rows),
                            adapter=dict(identifier_pattern=r"Q[0-9]+" if system == "wikidata" else r"[a-f0-9-]+",
                                         columns=dict(external_id_column=column, internal_id_column="loc_id",
                                                      source_release_column="edition", country_column="iso3",
                                                      internal_release_column="spine_vintage"))))
    catalog = dict(runtime_query_layouts=dict(global_admin0_2_point=layout), external_reference_bridges=bridges)
    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(api, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(api, "path_to_uri", str)
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(exchange, "load_geometry_catalog", lambda: catalog)
    monkeypatch.setattr(exchange, "_catalog_crosswalks", lambda **kw: [])
    api._translation_index.cache_clear()
    yield catalog
    api._translation_index.cache_clear()


@pytest.mark.parametrize("target,expected", [("wikidata", "Q1261"), ("overture_gers", GERS)])
def test_country_and_global_round_trip(catalog, target, expected):
    requests = [dict(from_system="loc_id", value=loc, to_system=target) for loc in ("USA-CO", CO)]
    for results in (exchange.convert_references_batch(requests),
                    [exchange.convert_reference(**r) for r in requests]):
        for row, req in zip(results, requests):
            assert row["ok"] and row["loc_id"] == req["value"]
            assert row["results"][0]["value"] == expected
    assert not api.lookup_loc_id_edges(target, "USA-CO", country_scope="CAN")
    assert not api.lookup_loc_id_edges(target, CO, source_release="wrong")
    assert api._translation_index.cache_info().misses == 1


def test_retired_county_is_not_a_current_bidirectional_alias(catalog):
    from mapmover.api_query_runtime import _global_aliases_for_preferred_loc_id

    assert api.administrative_loc_id_aliases([CT, HARTFORD, "USA-CT-003"]) == {CT: "USA-CT"}
    assert not api.country_loc_id_aliases("USA", [HARTFORD])
    assert not _global_aliases_for_preferred_loc_id("USA-CT-003", "unused.parquet")


def test_ct_point_mapping_uses_each_coordinate_and_preserves_global_ids(catalog, monkeypatch):
    import asyncio
    from mapmover.routes import mcp

    def point(lat, when=None):
        return dict(point=dict(lat=lat, lon=-72.7), as_of=when, deepest_resolved_loc_id=HARTFORD,
                    stack=[dict(loc_id=CT), dict(loc_id=HARTFORD)], matched=dict(loc_id=HARTFORD),
                    join_guidance=dict(scope_id="GLOBAL"))

    async def resolve(tool, fn, *args, **kwargs):
        if kwargs.get("as_of"):
            assert args[0] == "USA" and kwargs["as_of"] == "2021-01-01"
            return [dict(stack=[dict(admin_level=2, loc_id="USA-CT-003")])]
        assert kwargs["target_admin_level"] == 2 and kwargs["country_scope"] == "USA"
        assert len(args[0]) == 4
        return [dict(matched=dict(admin_level=2, loc_id=loc))
                for loc in ("USA-CT-110", "USA-CT-140", "USA-CT-003", "USA-MA-013")]

    monkeypatch.setattr(mcp, "run_mcp_blocking", resolve)
    batch = [point(41.76), point(41.67), point(41.76, "2021-01-01"), point(41.7), point(41.8)]
    asyncio.run(mcp._add_point_country_ids(batch))
    for item, expected in zip(batch, ["USA-CT-110", "USA-CT-140", "USA-CT-003", None, None]):
        assert item["matched"]["loc_id"] == item["deepest_resolved_loc_id"] == HARTFORD
        assert item["stack"][0]["country_loc_id"] == "USA-CT"
        for row in (item["stack"][1], item["matched"], item["join_guidance"]):
            assert row.get("country_loc_id") == expected
        assert item["join_guidance"].get("mapping") == ("point_containment" if expected else None)


def test_denver_and_ambiguous_ids(catalog):
    result = api.lookup_loc_id_edges_batch("overture_gers", [DEN, "USA-CO-031"])
    for loc in (DEN, "USA-CO-031"):
        edge, = result[loc]
        assert edge.external_id == DEN_GERS and edge.loc_id == DEN and not edge.is_equivalence
    assert not api.administrative_loc_id_aliases(["USA-X", "USA-Y", "USA-G1", "USA-Q", "USA-Z"])


def test_double_bridge_keeps_both_ids(catalog):
    result = exchange.convert_reference(from_system="wikidata", value="Q1261", to_system="overture_gers")
    assert result["ok"] and result["loc_id"] == "USA-CO"
    assert result["from"]["bridge_loc_id"] == CO
    assert result["results"][0]["value"] == GERS

def test_reviewed_region_cross_level_only(tmp_path, monkeypatch):
    path = tmp_path / "aliases.parquet"
    pq.write_table(pa.Table.from_pylist([
        dict(baseline_loc_id="ITA-G1-G2", preferred_loc_id="ITA-12", identity_kind="cross_level_equivalent"),
        dict(baseline_loc_id="ITA-G1-G3", preferred_loc_id="ITA-13", identity_kind=""),
        dict(baseline_loc_id="ITA-G1-G4", preferred_loc_id="FRA-14", identity_kind="cross_level_equivalent"),
    ]), path)
    monkeypatch.setattr(api, "DATA_ROOT", tmp_path)
    pairs = api._translation_index(path.name, hashlib.sha256(path.read_bytes()).hexdigest())
    assert pairs == {"ITA-12": "ITA-G1-G2", "ITA-G1-G2": "ITA-12"}
