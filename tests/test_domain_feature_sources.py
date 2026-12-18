"""Selected GLOBAL and MARINE point, licensing, and bridge regression checks."""
from types import SimpleNamespace

import pandas as pd
from shapely.geometry import Polygon
from shapely import to_wkb

from mapmover.runtime import bridge_mcp, domain_source_credits as credits, marine_geometry as marine


def test_exact_global_points_and_dateline(monkeypatch):
    from mapmover.queries import points
    geom = Polygon([(179, 0), (181, 0), (181, 1), (179, 0)])
    monkeypatch.setattr(marine, "global_point_banks", lambda: {"water_body": ("bbox", "lake")})
    monkeypatch.setattr(marine, "parquet_available", lambda _path: True)
    monkeypatch.setattr(marine, "read_bbox_candidates_for_points", lambda *_a, **kw: pd.DataFrame([
        dict(point_position=i, family=kw["family"], query_lon_shift=360,
             loc_id="GLOBAL-HYLAK-1", name="Lake") for i in (0, 1, 1)]))
    monkeypatch.setattr(points, "read_bounded_family_shape_rows", lambda *_a, **kw: [
        ("GLOBAL-HYLAK-1", "1.0", to_wkb(geom))])
    a, b = marine.resolve_global_points([dict(lon=-180, lat=.1), dict(lon=-180, lat=.9)], "water_body")
    assert a["water_body"]["matches"] == [{"loc_id": "GLOBAL-HYLAK-1", "name": "Lake", "family": "water_body"}]
    assert b["water_body"]["status"] == "no_point_overlap"
    monkeypatch.setattr(points, "read_bounded_family_shape_rows", lambda *_a, **kw: None)
    result = marine.resolve_global_points([dict(lon=-180, lat=.1)], "water_body")
    assert result[0]["water_body"]["error"]["code"] == "family_point_shape_budget_exceeded"


def test_domain_source_keys():
    cases = [
        ("GLOBAL", "ARG-NULL1-G261730980B33319795319357", 2, ("ARG", 2)),
        ("GLOBAL", "PRI", 0, "admin_0_supplemental"),
        ("GLOBAL", "GLOBAL-RGI-C0100001", None, "rgi7_complexes"),
        ("GLOBAL", "GLOBAL-RGI-G0100001", None, "rgi7_glaciers"),
        ("MARINE", "MARINE-XAGG-XSA", None, "pangaea_iho1953_named_water"),
        ("MARINE", "MARINE-XLG-XLE", None, "natural_earth_physical_10m"),
        ("MARINE", "MARINE-XOA-MRG23619", None, "seavox_v19_water_spine"),
        ("MARINE", "MARINE-MRZ-XOAAWMRGID49580", None, "marine_regions_archipelagic_waters_v4"),
        ("MARINE", "MARINE-MRZ-XOAUNKNOWNMRGID49580", None, None),
    ]
    for unit, loc, level, expected in cases:
        routes, = [r for r in credits.previous_routes().values()
                   if ("administrative" in r["banks"]) == (unit == "GLOBAL")]
        assert credits._source_key(routes, loc, level, None) == expected


def test_exact_credit_requires_selected_release(monkeypatch):
    release, pin = "future", "e"*64
    routes = dict(schema=1, contract=pin, banks={"geological_fault": "a"*64},
                  families={"geological_fault": ["gem_active_faults"]},
                  prefixes={"GLOBAL-GEM-": "gem_active_faults"})
    contract = dict(path="geometry/global/test.json", sha256=pin)
    profile = dict(release_unit_id="GLOBAL", release_id=release,
                   active_release=dict(runtime_artifacts=dict(source_contract=contract,
                       citation_routes=routes, family_shape_banks={"geological_fault": {"sha256": "a"*64}})))
    catalog = dict(domain_profiles=[profile])
    monkeypatch.setattr(credits, "_load", lambda *_: {
        "gem_active_faults": {"license": "CC BY-SA 4.0", "source_id": "gem_active_faults",
                              "attribution": "GEM", "license_policy": {"private": "hidden"}},
        "hydrolakes_v1": {"license": "Different license"}})
    identities = {"GLOBAL": {("GLOBAL-GEM-1", None, "geological_fault")}}
    row, = credits.domain_citations(catalog, identities)
    assert row["share_alike_basis"] == "CC BY-SA adaptation terms"
    assert row["loc_ids"] == ["GLOBAL-GEM-1"] and "license_policy" not in row
    routes["banks"]["geological_fault"] = "b"*64
    assert credits.domain_citations(catalog, identities) == []
    routes["banks"]["geological_fault"] = "a"*64
    contract["sha256"] = "different"
    assert credits.domain_citations(catalog, identities) == []


def test_overture_partition_join_is_exact_and_reproducible(monkeypatch):
    fingerprint, sha = "a"*64, "b"*64
    proof = dict(release_fingerprint=fingerprint, runtime_sha256=sha, manifest_sha256="c"*64)
    record = dict(manifest_path="test", runtime_artifact=dict(partition_join=proof))
    bridge = SimpleNamespace(release_fingerprint=fingerprint, runtime_sha256=sha, source_release="v")
    monkeypatch.setattr(bridge_mcp, "_edge_partitions", lambda *_: {("FRA", "global", "region"): ("part", "gen")})
    edge = dict(country_scope="FRA", internal_release="global", external_subtype="region",
                source_release="v", loc_id="FRA-G1", external_id="abc", relationship_type="overlaps")
    result = dict(edges=[dict(edge), dict(edge), dict(edge, external_subtype="county")])
    bridge_mcp._attach_edge_sources(result, bridge, record)
    proof["runtime_sha256"] = "d"*64
    assert not bridge_mcp._partition_proof(record, bridge)
    a, b, missing = result["edges"]
    assert a == b and a["partition_id"] == "part" and a["bridge_generation_id"] == "gen"
    assert len(a["edge_id"]) == len(a["edge_content_hash"]) == 64
    assert a["source_license_ref"] == "source_license"
    assert "partition_id" not in missing and result["edge_provenance_status"] == "partial"


def test_local_domain_credit_uses_pinned_install(tmp_path, monkeypatch):
    import hashlib
    import pytest
    from mapmover import paths, duckdb_helpers

    monkeypatch.setattr(paths, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(duckdb_helpers, "is_cloud_mode", lambda: False)
    monkeypatch.setattr(credits, "read_artifact_bytes", lambda *a, **kw: pytest.fail("remote read"))
    raw = b'{"release_unit":"GLOBAL","source_licenses":[{"source_id":"climate"}]}'
    pin = hashlib.sha256(raw).hexdigest()
    file = tmp_path / "geometry/contract.json"
    file.parent.mkdir()
    file.write_bytes(raw)
    credits._load.cache_clear()
    try:
        assert "climate" in credits._load("GLOBAL", "geometry/contract.json", pin)
        with pytest.raises(ValueError, match="digest mismatch"):
            credits._load("GLOBAL", "geometry/contract.json", "0" * 64)
        with pytest.raises(ValueError, match="data root"):
            credits._load("GLOBAL", "../contract.json", pin)
        with pytest.raises(ValueError, match="scope mismatch"):
            credits._load("MARINE", "geometry/contract.json", pin)
    finally:
        credits._load.cache_clear()
