"""Focused regressions for published Geometry MCP disaster loc_id consumers."""
from __future__ import annotations

import asyncio
import json
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pandas as pd
from shapely.geometry import Polygon

from mapmover.runtime import marine_geometry, reference_graph


class PublishedDisasterGeometryRoutes(unittest.TestCase):
    def test_global_baseline_id_owns_route_even_with_selected_country(self) -> None:
        global_id = "USA-G166186276B99594608635082"
        global_root = Path("global")
        with (
            patch.object(reference_graph, "is_cloud_mode", return_value=True),
            patch.object(reference_graph, "global_reference_graph_root", return_value=global_root),
            patch.object(reference_graph, "load_geometry_catalog") as catalog,
        ):
            self.assertEqual(reference_graph.graph_roots_for_loc_id(global_id), [global_root])
            catalog.assert_not_called()

    def test_mixed_batch_queries_each_id_only_in_its_own_graph(self) -> None:
        country, global_root = Path("country"), Path("global")
        country_id = "USA-ADM3-1"
        global_id = "USA-G166186276B99594608635082"
        routed = []

        def route(root, values, **kwargs):
            routed.append((root, values))
            return []

        with (
            patch.object(reference_graph, "graph_roots_for_loc_id",
                         side_effect=lambda value: [global_root] if value == global_id else [country]),
            patch.object(reference_graph, "_identity_route_paths", side_effect=route),
            patch.object(reference_graph, "_table_source_for_roots", return_value=None),
        ):
            self.assertEqual(reference_graph.identities([country_id, global_id], require_route=True), [])
        self.assertEqual(routed, [(country, [country_id]), (global_root, [global_id])])

    def test_catalog_family_bank_contract_omits_legacy_water_kind(self) -> None:
        from mapmover.routes import mcp

        selected = {"domain_profiles": [{
            "release_unit_id": "MARINE",
            "active_release": {
                "release_version": "1.2.0",
                "publication_status": "published",
                "runtime_artifacts": {"family_shape_banks": {"water_body": {}, "maritime_zone": {}},
                                      "bbox_index": {"path": "bbox"},
                                      "reference_graph": {"path": "graph"}},
            },
        }]}
        dispatched = object()
        with (
            patch.object(mcp, "load_geometry_catalog", return_value=selected),
            patch.object(mcp, "_execute_point_lookup_tool",
                         new=AsyncMock(return_value=dispatched)) as lookup,
        ):
            for family in ("water_body", "maritime_zone"):
                for coords in ({"lon": 23.3, "lat": 39.7}, {"points": [{"lon": 23.3, "lat": 39.7}]}):
                    with self.subTest(family=family, coords=coords):
                        result = asyncio.run(mcp._execute_resolve_point_tool.__wrapped__(
                            None, {"scope_id": "MARINE", "family": family, **coords}, "gate4",
                        ))
                        self.assertIs(result, dispatched)
                        payload = lookup.call_args.args[1]
                        self.assertNotIn("water_kind", payload)
                        self.assertEqual(payload["point_scope_id"], "MARINE")
                        self.assertEqual(payload["family"], family)
            self.assertEqual(lookup.await_count, 4)

    def test_marine_missing_or_invalid_selector_returns_actionable_error(self) -> None:
        from mapmover.routes import mcp

        with (
            patch.object(mcp, "_marine_point_routes", return_value=({"water_body", "maritime_zone"}, True)),
            patch.object(marine_geometry, "global_point_banks", return_value={}),
            patch.object(mcp, "_execute_point_lookup_tool", new=AsyncMock()) as lookup,
        ):
            for scope, family, code in (
                ("MARINE", None, "point_family_required"),
                ("MARINE", "", "point_family_required"),
                ("MARINE", "marine", "invalid_point_family"),
                ("MARINE", "administrative", "invalid_point_family"),
                ("GLOBAL", "marine", "invalid_point_family"),
            ):
                with self.subTest(scope=scope, family=family):
                    args = {"scope_id": scope, "lat": 10, "lon": -40}
                    if family is not None:
                        args["family"] = family
                    response = asyncio.run(mcp._execute_resolve_point_tool.__wrapped__(None, args, "marine"))
                    result = json.loads(response.body)["result"]
                    self.assertTrue(result["isError"])
                    error = result["structuredContent"]["error"]
                    self.assertEqual(error["code"], code)
                    for selector in ("MARINE", "water_body", "maritime_zone"):
                        self.assertIn(selector, error["message"])
            lookup.assert_not_awaited()

    def test_marine_point_guidance_uses_scope_and_published_families(self) -> None:
        from contracts.mcp_surface import build_mcp_instructions, build_tool_definitions

        definitions = {tool["name"]: tool for tool in build_tool_definitions()}
        for text in (build_mcp_instructions(), definitions["resolve_point"]["description"],
                     *(definitions[name]["inputSchema"]["properties"]["family"]["description"]
                       for name in ("resolve_point", "resolve_deep_point"))):
            self.assertIn("MARINE", text)
            self.assertIn("water_body", text)
            self.assertIn("maritime_zone", text)
            self.assertNotIn("use marine for", text.lower())

    def test_future_marine_release_uses_declared_family_banks(self) -> None:
        profile = {"domain_profiles": [{
            "release_unit_id": "MARINE",
            "active_release": {
                "release_version": "1.2.0",
                "publication_status": "published",
                "runtime_artifacts": {
                    "bbox_index": {"path": "bbox"},
                    "reference_graph": {"path": "graph"},
                    "family_shape_banks": {"water_body": {"path": "water"}},
                },
            },
        }]}
        with (
            patch.object(marine_geometry, "load_geometry_catalog", return_value=profile),
            patch.object(marine_geometry, "is_cloud_mode", return_value=True),
            patch.object(reference_graph, "marine_reference_graph_root", return_value=Path("graph")),
            patch.object(marine_geometry, "catalog_artifact_path",
                         side_effect=lambda root, record: Path(record["path"])),
        ):
            layout = marine_geometry._marine_family_point_paths()
        self.assertEqual(layout, {"bbox": Path("bbox"),
                                  "banks": {"water_body": Path("water")}})

    def test_catalog_family_bank_water_body_returns_spine_identity(self) -> None:
        shape = Polygon([(-1, -1), (1, -1), (1, 1), (-1, 1)])
        bbox = pd.DataFrame([{"point_position": 0, "loc_id": "XOP",
                              "family": "water_body", "name": "PACIFIC OCEAN",
                              "query_lon_shift": 0}])
        exact = pd.DataFrame([{"loc_id": "XOP", "name": "PACIFIC OCEAN",
                               "geometry": shape.wkb}])
        with (
            patch.object(marine_geometry, "parquet_available", return_value=True),
            patch.object(marine_geometry, "read_bbox_candidates_for_points", return_value=bbox),
            patch.object(marine_geometry, "read_marine_point_rows", return_value=exact),
            patch.object(reference_graph, "identities",
                         return_value=[{"loc_id": "XOP", "family": "water_body",
                                        "admin_level": 0, "parent_loc_id": "MARINE"}]),
        ):
            result = marine_geometry._resolve_marine_family_bank_points(
                [{"lon": 0, "lat": 0}], "water_body", None,
                {"bbox": Path("bbox.parquet"),
                 "banks": {"water_body": Path("water.parquet")}},
            )
        self.assertEqual(result[0]["matches"][0]["loc_id"], "XOP")
        self.assertEqual(result[0]["matches"][0]["admin_level"], 0)
        self.assertEqual(result[0]["matches"][0]["parent_id"], "MARINE")

    def test_marine_provider_zone_group_preserves_distinct_components(self) -> None:
        rows = {
            "MARINE-MRZ-XOPEEZMRGID8323": {
                "source_keys_json": '["XOP-EEZ-MRGID-8323"]',
                "source_manifest_sha256": "a" * 64,
                "source_edition": "12 (2023-10-25)",
            },
            "MARINE-MRZ-XSREEZMRGID8323": {
                "source_keys_json": '["XSR-EEZ-MRGID-8323"]',
                "source_manifest_sha256": "a" * 64,
                "source_edition": "12 (2023-10-25)",
            },
        }
        matches = [{"loc_id": value, "name": "Australian Exclusive Economic Zone",
                    "family": "maritime_zone"} for value in rows]
        groups = marine_geometry._marine_provider_zone_groups(matches, rows)
        self.assertEqual(len(groups), 1)
        self.assertEqual(groups[0]["provider_zone_id"], "MRGID-8323")
        self.assertEqual([item["loc_id"] for item in groups[0]["components"]], sorted(rows))
        self.assertEqual({item["scope_id"] for item in groups[0]["components"]}, {"XOP", "XSR"})
        self.assertEqual({item["source_key"] for item in groups[0]["components"]}, {
            "XOP-EEZ-MRGID-8323",
            "XSR-EEZ-MRGID-8323",
        })
        rows[matches[1]["loc_id"]]["source_manifest_sha256"] = "b" * 64
        self.assertEqual(marine_geometry._marine_provider_zone_groups(matches, rows), [])

    def test_marine_provider_zone_group_requires_pinned_source(self) -> None:
        row = {
            "source_keys_json": '["XOP-EEZ-MRGID-8323"]',
            "source_edition": "12 (2023-10-25)",
        }
        self.assertIsNone(marine_geometry._marine_provider_zone_component(row))
        self.assertIsNone(marine_geometry._marine_provider_zone_component(
            {**row, "source_manifest_sha256": "a" * 64, "source_keys_json": '["XOP-UNKNOWN"]'},
        ))

    def test_marine_point_returns_one_match_per_provider_zone(self) -> None:
        scope_keys = ["XOP-EEZ-MRGID-8323", "XST-EEZ-MRGID-8323", "XST-TS-MRGID-8323"]
        shape = Polygon([(-1, -1), (1, -1), (1, 1), (-1, 1)])
        bbox = pd.DataFrame([{"point_position": 0, "loc_id": key, "family": "maritime_zone",
                              "name": key, "query_lon_shift": 0} for key in scope_keys])
        exact = pd.DataFrame([{"loc_id": key, "name": key, "geometry": shape.wkb,
                               "source_keys_json": json.dumps([key]), "source_edition": "12",
                               "source_manifest_sha256": "a" * 64} for key in scope_keys])
        with (
            patch.object(marine_geometry, "parquet_available", return_value=True),
            patch.object(marine_geometry, "read_bbox_candidates_for_points", return_value=bbox),
            patch.object(marine_geometry, "read_marine_point_rows", return_value=exact),
        ):
            result, = marine_geometry._resolve_marine_family_bank_points(
                [{"lon": 0, "lat": 0}], "maritime_zone", None,
                {"bbox": Path("bbox.parquet"), "banks": {"maritime_zone": Path("zone.parquet")}},
            )
        self.assertEqual([row["loc_id"] for row in result["matches"]], [scope_keys[0], scope_keys[2]])
        self.assertEqual(result["matches"][0]["matched_component_loc_ids"], scope_keys[:2])


if __name__ == "__main__":
    unittest.main()
