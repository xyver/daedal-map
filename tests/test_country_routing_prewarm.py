"""Release pin checks for the bounded hosted country routing prewarm."""
from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from mapmover.runtime import geometry_catalog, published_artifacts, reference_prewarm


class CountryRoutingPrewarmTests(unittest.TestCase):
    def test_failed_routing_validation_does_not_stage_new_catalog(self) -> None:
        previous = geometry_catalog._geometry_catalog_prefetch
        try:
            geometry_catalog._geometry_catalog_prefetch = (8, {"country_profiles": [{"country_code": "USA"}]})
            with mock.patch.object(geometry_catalog, "_is_cloud_mode", return_value=True), \
                    mock.patch.object(geometry_catalog, "_fetch_geometry_catalog_from_s3",
                                      return_value={"country_profiles": [{"country_code": "CAN"}]}), \
                    mock.patch.object(geometry_catalog, "_merge_crosswalks", side_effect=lambda payload: payload):
                with self.assertRaisesRegex(RuntimeError, "index unavailable"):
                    geometry_catalog.refresh_geometry_catalog(
                        validate=lambda _: (_ for _ in ()).throw(RuntimeError("index unavailable"))
                    )
            self.assertEqual(geometry_catalog._geometry_catalog_prefetch[0], 8)
        finally:
            geometry_catalog._geometry_catalog_prefetch = previous

    def test_selected_country_indexes_are_hydrated_and_hash_checked(self) -> None:
        country = "CAN"
        release_id = "can_geometry_1_0_0"
        base = f"geometry/countries/{country}"
        exact = f"{base}/admin_spine/exact/{release_id}/"
        graph = f"{base}/reference/{release_id}/"
        discovery = f"{base}/reference_discovery/"
        manifest_path = f"{base}/releases/1.0.0/manifest.json"
        payloads = {
            exact + "loc_id_routes.parquet": b"admin routes",
            graph + "identity_routes.parquet": b"identity routes",
            discovery + "identifier_index.parquet": b"discovery routes",
            "geometry/domains/MARINE/local_full/marine_v1/reference/identities.parquet": b"marine identities",
            "geometry/domains/MARINE/local_full/marine_v1/reference/relationships.parquet": b"marine relationships",
            "geometry/runtime/global_admin0_point/releases/1.1.1/component_bbox_index.parquet": b"global component index",
            "geometry/global/local_full/global_baseline_1_1_1/bbox_index.parquet": b"shallow bbox",
            "geometry/runtime/global_admin0_2_point/releases/1.1.2/preferred_lookup.parquet": b"shallow lookup",
        }
        digest = lambda value: hashlib.sha256(value).hexdigest()
        manifest = {
            "release_unit": {"id": country},
            "runtime": {"exact": exact, "reference": f"{base}/reference/"},
            "objects": [
                {"source_paths": [path], "sha256": digest(payloads[path])}
                for path in (exact + "loc_id_routes.parquet", graph + "identity_routes.parquet")
            ],
        }
        controls = {
            manifest_path: manifest,
            graph + "manifest.json": {"release_id": "graph_v1"},
            discovery + "manifest.json": {
                "status": "PASS", "artifact": "identifier_index.parquet",
                "source_graphs": {country: {"release_id": "graph_v1"}},
                "sha256": digest(payloads[discovery + "identifier_index.parquet"]),
            },
        }
        manifest_bytes = json.dumps(manifest).encode()
        controls[f"{base}/index.json"] = {
            "release_unit": {"id": country},
            "current": {"release_id": release_id, "version": "1.0.0",
                        "manifest": {"path": manifest_path, "sha256": digest(manifest_bytes)}},
        }
        catalog = {"runtime_query_layouts": {"global_admin0_2_point": {
            "layout_id": "global_admin0_2_point_query_v1",
            "bbox_index": {"path": "geometry/global/local_full/global_baseline_1_1_1/bbox_index.parquet",
                           "bytes": len(payloads["geometry/global/local_full/global_baseline_1_1_1/bbox_index.parquet"]),
                           "sha256": digest(payloads["geometry/global/local_full/global_baseline_1_1_1/bbox_index.parquet"])},
            "preferred_lookup": {"path": "geometry/runtime/global_admin0_2_point/releases/1.1.2/preferred_lookup.parquet",
                                 "bytes": len(payloads["geometry/runtime/global_admin0_2_point/releases/1.1.2/preferred_lookup.parquet"]),
                                 "sha256": digest(payloads["geometry/runtime/global_admin0_2_point/releases/1.1.2/preferred_lookup.parquet"])},
        }, "global_admin0_point": {
            "layout_id": "global_admin0_point_query_v3",
            # Global 1.2.0 intentionally inherits the pinned 1.1.1 index.
            "full_release": {"version": "1.2.0"},
            "component_bbox_index": {
                "path": "geometry/runtime/global_admin0_point/releases/1.1.1/component_bbox_index.parquet",
                "sha256": digest(payloads["geometry/runtime/global_admin0_point/releases/1.1.1/component_bbox_index.parquet"]),
            },
        }}, "country_profiles": [{
            "country_code": country, "release_status": "published",
            "release_id": release_id, "release_version": "1.0.0",
        }], "domain_profiles": [{
            "release_unit_id": "MARINE", "active_release": {
                "publication_status": "published",
                "version_manifest_path": "geometry/domains/MARINE/local_full/marine_v1/manifest.json",
            },
        }]}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for path, content in payloads.items():
                local = root / path
                local.parent.mkdir(parents=True, exist_ok=True)
                local.write_bytes(content)

            def read(relative, *, lane):
                return json.dumps(controls[relative]).encode()

            def resolve(relative, *, lane, max_bytes):
                return root / relative

            with mock.patch.object(published_artifacts, "artifact_cache_enabled", return_value=True), \
                    mock.patch.object(published_artifacts, "artifact_ref", return_value=SimpleNamespace(prefix="published/")), \
                    mock.patch.object(published_artifacts, "artifact_prefix", return_value="published/"), \
                    mock.patch.object(published_artifacts, "read_artifact_bytes", side_effect=read), \
                    mock.patch.object(published_artifacts, "resolve_artifact_path", side_effect=resolve), \
                    mock.patch.object(published_artifacts, "pin_artifact_paths", return_value=43) as pin, \
                    mock.patch.object(geometry_catalog, "load_geometry_catalog", return_value=catalog):
                result = reference_prewarm.prewarm_country_routing_indexes()
                self.assertEqual(result["countries"], [country])
                self.assertEqual(result["index_bytes"], sum(
                    len(value) for key, value in payloads.items()
                    if "MARINE" not in key and "global_admin0_point" not in key
                    and "global_admin0_2_point" not in key and "global_baseline_1_1_1" not in key
                ))
                self.assertEqual(result["marine_reference_bytes"], sum(
                    len(value) for key, value in payloads.items() if "MARINE" in key
                ))
                self.assertEqual(result["global_component_bbox_bytes"], len(
                    payloads["geometry/runtime/global_admin0_point/releases/1.1.1/component_bbox_index.parquet"]
                ))
                self.assertEqual(result["global_shallow_index_bytes"], len(b"shallow bbox") + len(b"shallow lookup"))
                self.assertEqual(result["pinned_bytes"], 43)
                self.assertEqual(len(pin.call_args.args[0]), 13)
                self.assertTrue(reference_prewarm.country_routing_selection_is_warm(catalog))
                # Marine 1.1.0 selects a pinned partitioned graph, not the old flat Reference files.
                marine_release = catalog["domain_profiles"][0]["active_release"]
                graph_path = "geometry/marine/releases/1.1.0/reference_graph/manifest.json"
                graph_root = "geometry/marine/releases/1.1.0/reference_graph/"
                graph_files = {
                    "identity_routes.parquet": b"marine identity routes",
                    "relationship_partitions.parquet": b"marine relationship partitions",
                }
                graph_manifest = {
                    "scope_id": "MARINE", "release_id": "marine_geometry_1_1_0",
                    "output_hashes": {name: digest(data) for name, data in graph_files.items()},
                }
                controls[graph_path] = graph_manifest
                for name, data in graph_files.items():
                    local = root / (graph_root + name)
                    local.parent.mkdir(parents=True, exist_ok=True)
                    local.write_bytes(data)
                marine_release.update({
                    "release_id": "marine_geometry_1_1_0", "release_version": "1.1.0",
                    "runtime_artifacts": {"reference_graph": {
                        "path": graph_path, "sha256": digest(json.dumps(graph_manifest).encode()),
                    }},
                })
                graph_result = reference_prewarm.prewarm_country_routing_indexes()
                self.assertEqual(graph_result["marine_reference_bytes"], sum(map(len, graph_files.values())))
                (root / (graph_root + "identity_routes.parquet")).write_bytes(b"wrong")
                with self.assertRaisesRegex(ValueError, "Marine Reference artifact hash mismatch"):
                    reference_prewarm.prewarm_country_routing_indexes()
                marine_release.pop("runtime_artifacts")
                catalog["runtime_query_layouts"]["global_admin0_point"]["full_release"]["version"] = "1.1.0"
                with self.assertRaisesRegex(ValueError, "admitted path or hash pin"):
                    reference_prewarm.prewarm_country_routing_indexes()
                catalog["runtime_query_layouts"]["global_admin0_point"]["full_release"]["version"] = "1.2.0"
                changed = json.loads(json.dumps(catalog))
                changed["runtime_query_layouts"]["global_admin0_point"]["component_bbox_index"]["sha256"] = "0" * 64
                self.assertFalse(reference_prewarm.country_routing_selection_is_warm(changed))

                (root / (graph + "identity_routes.parquet")).write_bytes(b"wrong bytes")
                with self.assertRaisesRegex(ValueError, "hash mismatch"):
                    reference_prewarm.prewarm_country_routing_indexes()
