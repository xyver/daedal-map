import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mapmover import catalog_cache_policy
from mapmover.runtime import geometry_catalog, reference_graph


def test_country_discovery_uses_catalog_pinned_sibling_manifest(tmp_path, monkeypatch):
    selected = tmp_path / "geometry/units/USA/releases/r1/selected"
    root = selected / "reference_graph_v13"
    locator = selected / "reference_discovery_v13" / "manifest.json"
    locator.parent.mkdir(parents=True)
    locator.with_name("identifier_index.parquet").touch()
    raw = json.dumps({"status": "PASS", "schema_version": "reference_discovery_index_v1",
        "artifact": "identifier_index.parquet", "source_graphs": {
            "USA": {"release_id": "r1", "root": root.relative_to(tmp_path).as_posix()}}}).encode()
    locator.write_bytes(raw)
    profile = {"country_code": "USA", "reference_discovery_manifest": {
        "path": locator.relative_to(tmp_path).as_posix(), "sha256": hashlib.sha256(raw).hexdigest()}}
    monkeypatch.setattr(reference_graph, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(reference_graph, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    monkeypatch.setattr(reference_graph, "reference_graph_roots", lambda: {"USA": root})
    monkeypatch.setattr(reference_graph, "_graph_json", lambda _: {"release_id": "r1"})
    assert reference_graph._country_discovery_index_current("USA", False, str(root))
    reference_graph._country_discovery_index_current.cache_clear()
    locator.write_bytes(raw + b"\n")
    assert not reference_graph._country_discovery_index_current("USA", False, str(root))
    reference_graph._country_discovery_index_current.cache_clear()


def test_warm_country_graph_and_partition_authority_follow_catalog_activation(tmp_path, monkeypatch):
    base = "geometry/units/TST/releases/tst_release/selected"
    release = "geometry/countries/TST/releases/1.4.0"
    first_root = f"{base}/graph_v11"
    second_root = f"{base}/graph_v12"
    first_manifest = f"{release}/control_v11/contained_manifest.json"
    second_manifest = f"{release}/control_v12/contained_manifest.json"
    first_partition = f"{first_root}/identities.parquet"
    second_partition = f"{second_root}/identities.parquet"
    first_containment = f"{first_root}/containment.parquet"
    second_containment = f"{second_root}/containment.parquet"

    def profile(root, manifest):
        return {"country_code": "TST", "release_id": "tst_release", "release_version": "1.4.0",
                "release_status": "published", "reference_graph_manifest": f"{root}/manifest.json",
                "release_manifest_path": manifest}

    def contained(root, path, digest, containment, containment_digest):
        return {"release_id": "tst_release", "version": "1.4.0",
                "runtime": {"reference_graph": f"{root}/manifest.json"},
                "objects": [{"source_paths": [path], "sha256": digest},
                            {"source_paths": [containment], "sha256": containment_digest}]}

    manifests = {first_manifest: contained(first_root, first_partition, "a" * 64, first_containment, "c" * 64),
                 second_manifest: contained(second_root, second_partition, "b" * 64, second_containment, "d" * 64),
                 f"{first_root}/manifest.json": {"country": "TST"},
                 f"{second_root}/manifest.json": {"country": "TST"}}
    predecessor = {"country_profiles": [profile(first_root, first_manifest)], "crosswalks": [{}]}
    successor = {"country_profiles": [profile(second_root, second_manifest)], "crosswalks": [{}]}
    active = predecessor
    ttl = catalog_cache_policy.CONTROL_CATALOG_CACHE_TTL_SECONDS
    now = 101 * ttl

    def fetch_catalog(path, *, lane):
        assert (path, lane) == ("geometry/geometry_catalog.json", "active")
        return active

    monkeypatch.setattr(catalog_cache_policy, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(geometry_catalog, "_is_cloud_mode", lambda: True)
    monkeypatch.setattr(geometry_catalog, "read_artifact_json", fetch_catalog)
    monkeypatch.delenv("GEOGRAPHY_STAGING_CATALOG_KEY", raising=False)
    monkeypatch.setattr(reference_graph, "DATA_ROOT", tmp_path)
    monkeypatch.delenv(reference_graph.ENV_NAME, raising=False)
    monkeypatch.setattr(reference_graph, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(reference_graph, "parquet_columns", lambda _: ["path"])
    monkeypatch.setattr(reference_graph, "read_artifact_json", lambda path, *, lane: manifests[path])

    geometry_catalog.clear_geometry_catalog_cache()
    reference_graph.clear_reference_graph_cache()

    def assert_selected(root, partition, digest, containment, containment_digest):
        graph = reference_graph.reference_graph_roots()["TST"]
        assert graph == tmp_path / root
        assert reference_graph.published_partition_path(graph, partition, digest * 64) == tmp_path / partition
        assert reference_graph.published_partition_path(graph, containment, containment_digest * 64) == tmp_path / containment

    try:
        # Candidate payload is already readable. The selector still owns the published route.
        assert_selected(first_root, first_partition, "a", first_containment, "c")
        now += ttl
        assert_selected(first_root, first_partition, "a", first_containment, "c")
        active = successor
        assert_selected(first_root, first_partition, "a", first_containment, "c")
        now += ttl
        assert_selected(second_root, second_partition, "b", second_containment, "d")
        active = predecessor
        now += ttl
        assert_selected(first_root, first_partition, "a", first_containment, "c")
    finally:
        geometry_catalog.clear_geometry_catalog_cache()
        reference_graph.clear_reference_graph_cache()


def test_published_graph_root_uses_admitted_roster_when_parquet_reads_are_cold(tmp_path, monkeypatch):
    relative = "geometry/countries/TST/releases/1.4.1/reference_graph"
    profile = {"country_code": "TST", "release_id": "tst_release", "release_version": "1.4.1",
               "release_status": "published", "reference_graph_manifest": f"{relative}/manifest.json"}
    manifest = {"country": "TST", "status": "PASS", "output_hashes": {
        "identity_partitions.parquet": "a" * 64, "endpoint_families.parquet": "b" * 64,
    }}
    parquet_attempts = []

    def unavailable(path):
        parquet_attempts.append(path)
        raise TimeoutError("temporary artifact read failure")

    monkeypatch.setattr(reference_graph, "DATA_ROOT", tmp_path)
    monkeypatch.delenv(reference_graph.ENV_NAME, raising=False)
    monkeypatch.setattr(reference_graph, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(reference_graph, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    monkeypatch.setattr(reference_graph, "read_artifact_json", lambda *_args, **_kwargs: manifest)
    monkeypatch.setattr(reference_graph, "parquet_columns", unavailable)

    reference_graph.clear_reference_graph_cache()
    try:
        assert reference_graph.reference_graph_roots() == {"TST": tmp_path / relative}
        assert parquet_attempts == []
    finally:
        reference_graph.clear_reference_graph_cache()


class AliasConnection:
    description = [(name,) for name in (
        "external_id", "reference_system", "loc_id", "country_scope",
    )]

    def __init__(self):
        self.sql = ""
        self.parameters = []

    def execute(self, sql, parameters):
        self.sql = sql
        self.parameters = parameters
        return self

    def fetchall(self):
        return [("TST-01", "public.tst.admin", "TST-01", "TST")]

    def close(self):
        pass


def test_selected_release_alias_partitions_replace_missing_discovery_index(tmp_path):
    root = tmp_path / "geometry" / "units" / "TST" / "releases" / "r1" / "selected" / "graph"
    connection = AliasConnection()
    manifest = {"status": "PASS", "graph_scope": "country", "country": "TST", "release_id": "r1"}
    with (
        patch.object(reference_graph, "DATA_ROOT", tmp_path),
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "reference_graph_roots", return_value={"TST": root}),
        patch.object(reference_graph, "marine_reference_graph_root", return_value=None),
        patch.object(reference_graph, "global_reference_graph_root", return_value=None),
        patch.object(reference_graph, "_country_discovery_index_current", return_value=False),
        patch.object(reference_graph, "_graph_json", return_value=manifest),
        patch.object(reference_graph, "_selected_alias_paths", return_value=[Path("selected_alias.parquet")]),
        patch.object(reference_graph, "_table_source_for_roots", return_value="['selected_alias.parquet']") as source,
        patch.object(reference_graph, "_connection", return_value=connection),
    ):
        rows = reference_graph.indexed_public_alias_candidates(["TST-01"])
    assert rows == {"TST-01": [{"external_id": "TST-01", "reference_system": "public.tst.admin", "loc_id": "TST-01", "country_scope": "TST"}]}
    source.assert_called_once_with("aliases", [root], selected_paths=[Path("selected_alias.parquet")])
    assert "selected_alias.parquet" in connection.sql
    assert "? AS country_scope" in connection.sql
    assert "TST-01" in connection.parameters


def test_legacy_graph_without_discovery_index_remains_unavailable(tmp_path):
    root = tmp_path / "geometry" / "countries" / "TST" / "reference_graph"
    with (
        patch.object(reference_graph, "DATA_ROOT", tmp_path),
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "reference_graph_roots", return_value={"TST": root}),
        patch.object(reference_graph, "marine_reference_graph_root", return_value=None),
        patch.object(reference_graph, "global_reference_graph_root", return_value=None),
        patch.object(reference_graph, "_country_discovery_index_current", return_value=False),
        patch.object(reference_graph, "_graph_json", return_value={"status": "PASS", "graph_scope": "country", "country": "TST", "release_id": "r1"}),
    ):
        assert reference_graph.indexed_public_alias_candidates(["TST-01"]) is None




def test_selected_alias_route_index_limits_payload_partitions():
    root = Path('geometry/units/TST/releases/r1/selected/graph')
    official = 'payload/postal/alias_00.parquet'
    public = 'payload/admin/alias_00.parquet'
    rows = [('usa.census.2020.zcta5.geoid', official), ('public.tst.admin', public)]
    paths = {official: Path('official.parquet'), public: Path('public.parquet')}
    with (
        patch.object(reference_graph, '_alias_system_index_rows', return_value=rows),
        patch.object(reference_graph, '_partition_source_map', return_value=paths),
    ):
        assert reference_graph._selected_alias_paths(root, prefixes=('public.',)) == [paths[public]]
        assert reference_graph._selected_alias_paths(root, systems=('usa.census.2020.zcta5.geoid',)) == [paths[official]]
        assert reference_graph._selected_alias_paths(root, prefixes=('daedalmap.public.',)) == []


def test_selected_place_conversion_does_not_scan_admin_crosswalks():
    from mapmover.runtime import reference_exchange

    place = "TST-XX-PLACE-72000"
    postal = "TST-ZCTA-62712"
    catalog = {"reference_systems": [{
        "system": "overlay_zcta", "country_code": "TST", "callable": True,
        "publication_status": "published", "graph_family_id": "postal_area",
    }]}
    edge = {
        "source_loc_id": place, "target_loc_id": postal,
        "source_family": "place_or_municipality", "target_family": "postal_area",
        "relationship_type": "spatial_overlap", "is_primary": True,
    }
    with (
        patch.object(reference_exchange, "resolve_loc_id_input", return_value={"ok": True, "loc_id": place}),
        patch.object(reference_exchange, "classify_loc_id_family", return_value="admin_local"),
        patch.object(reference_exchange, "infer_admin_level_from_loc_id", return_value=3),
        patch.object(reference_exchange, "translate_loc_id_to_geometry_id", return_value=None),
        patch.object(reference_exchange, "translate_geometry_id_to_local_id", return_value=None),
        patch.object(reference_exchange, "legacy_geometry_ids_for_local_id", return_value=[]),
        patch.object(reference_exchange, "admitted_external_adapters", return_value=[]),
        patch.object(reference_exchange, "_crosswalk_artifacts", side_effect=AssertionError("non-admin crosswalk scan")),
        patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog),
        patch.object(reference_graph, "identity", return_value={"family": "place_or_municipality"}),
        patch.object(reference_graph, "aliases_for_loc_id", return_value=[]),
        patch.object(reference_graph, "relationships_for_loc_id", return_value=[edge]) as graph_edges,
    ):
        result = reference_exchange.loc_id_references(place, systems=["overlay_zcta"], iso3="TST")
    assert result["ok"] is True
    assert any(row.get("system") == "overlay_zcta" and row.get("value") == postal
               for row in result["references"])
    assert graph_edges.call_args.kwargs["counterpart_families"] == {"overlay_zcta", "postal_area"}


def test_unrouted_alias_system_does_not_open_other_family_partitions():
    root = Path("selected_graph")
    with (
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "graph_roots_for_loc_id", return_value=[root]),
        patch.object(reference_graph, "_route_paths", return_value=[]) as route,
        patch.object(reference_graph, "_connection", side_effect=AssertionError("alias payload opened")),
    ):
        assert reference_graph.aliases_for_loc_id(
            "TST-XX-PLACE-72000", systems={"overlay_zcta"},
        ) == []
    assert route.call_args.args[1] == reference_graph.ALIAS_SYSTEM_ROUTE_INDEX


def test_ranked_relationship_read_limits_distinct_zctas_after_filtering(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    county = "TST-COUNTY"

    def write(name, rows):
        path = tmp_path / name
        pq.write_table(pa.Table.from_pylist(rows), path)
        return {"resolved_path": path}

    def incoming(zip_id, county_share, vintage="2026"):
        return {
            "source_loc_id": zip_id, "target_loc_id": county,
            "source_area_share": 0.95, "target_area_share": county_share,
            "relationship_vintage": vintage,
        }

    partitions = [
        write("first.parquet", [
            incoming("TST-ZCTA-001", 0.00001),
            incoming("TST-ZCTA-300", 0.3),
        ]),
        write("second.parquet", [
            incoming("TST-OTHER-01", 0.9),
            incoming("TST-ZCTA-400", 0.4, "zcta@2025"),
            incoming("TST-ZCTA-400", 0.4, "zcta@2026"),
            incoming("TST-ZCTA-250", 0.25),
        ]),
    ]
    with (
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "graph_roots_for_loc_id", return_value=[tmp_path]),
        patch.object(reference_graph, "identity", return_value={"family": "admin_2"}),
        patch.object(reference_graph, "_relationship_route_records",
                     side_effect=lambda _, family, endpoint, counterparts:
                     partitions if endpoint == "target_family" else []),
    ):
        rows = reference_graph.relationships_for_loc_id(
            county, limit=2, counterpart_families={"postal_area"},
            counterpart_prefixes=("TST-ZCTA-",), rank_overlap=True, min_overlap_share=0.1,
        )
        edition_rows = reference_graph.relationships_for_loc_id(
            county, limit=2, counterpart_families={"postal_area"},
            counterpart_edition="zcta", rank_overlap=True,
        )
    assert [(row["source_loc_id"], row["target_area_share"]) for row in rows] == [
        ("TST-ZCTA-400", 0.4), ("TST-ZCTA-300", 0.3),
    ]
    assert rows[0]["relationship_vintage"] == "zcta@2026"
    assert [row["source_loc_id"] for row in edition_rows] == ["TST-ZCTA-400"]


def test_owner_partitioned_admin_parent_lookup_skips_other_states(tmp_path):
    partition_dir = tmp_path / "serving_layout" / "deep"
    ct = partition_dir / "USA-CT.parquet"
    ma = partition_dir / "USA-MA.parquet"
    routes = [{"resolved_path": path, "evidence_class": "admin_spine_parent_column"}
              for path in (ma, ct)]
    with (
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "graph_roots_for_loc_id", return_value=[tmp_path]),
        patch.object(reference_graph, "identity", return_value={"family": "admin_3"}),
        patch.object(reference_graph, "_relationship_route_records", return_value=routes),
        patch.object(reference_graph, "parquet_columns", return_value=[]) as opened,
    ):
        try:
            reference_graph.relationships_for_loc_id("USA-CT-001-071400", direction="incoming")
        except reference_graph.ReferenceRouteUnavailable:
            pass
    opened.assert_called_once_with(ct)


def test_selected_graph_exact_codes_without_derivative(tmp_path, monkeypatch):
    import pytest
    import pyarrow as pa
    import pyarrow.parquet as pq
    g = reference_graph
    root = tmp_path / "geometry/units/DEU/releases/r1/selected/runtime/reference_graph"
    root.mkdir(parents=True)
    payload = root / "native.parquet"
    pq.write_table(pa.Table.from_pylist([
        {"reference_system": "admin.native_id", "external_id": key, "loc_id": loc}
        for key, loc in [("091620000000", "DEU-09-1-62-NULL4-0000000"), ("000000000000", "DEU")]
    ]), payload)
    monkeypatch.setattr(g, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(g, "reference_graph_available", lambda: True)
    monkeypatch.setattr(g, "reference_graph_roots", lambda: {"DEU": root})
    monkeypatch.setattr(g, "_country_discovery_index_current", lambda *a: False)
    monkeypatch.setattr(g, "_country_discovery_pin", lambda c: {})
    monkeypatch.setattr(g, "_graph_json", lambda p: dict(status="PASS", graph_scope="country", country="DEU", release_id="r1"))
    monkeypatch.setattr(g, "_alias_system_index_rows", lambda *a: (("admin.native_id", "native"),))
    monkeypatch.setattr(g, "_partition_source_map", lambda *a: {"native": payload})
    monkeypatch.setattr(g, "path_to_uri", str)
    rows = g.identify_aliases(["09162000", "00000000", "091620000000"], iso3="DEU")
    assert [r["external_id"] for r in rows] == ["09162000", "091620000000"]
    assert rows[0]["regional_key"] == "091620000000"
    assert g.identify_aliases(["09162000"], iso3="DEU", reference_system="admin.native_id") == rows[:1]
    assert not g.identify_aliases(["09162000"], iso3="DEU", reference_system="other")
    monkeypatch.setattr(g, "_country_discovery_pin", lambda c: {"sha256": "broken"})
    with pytest.raises(g.ReferenceRouteUnavailable):
        g.identify_aliases(["09162000"], iso3="DEU")
