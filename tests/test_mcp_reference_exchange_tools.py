from __future__ import annotations

import base64
import gzip
import io
import copy
import json
import unittest
from datetime import date, datetime
from unittest import mock

import pandas as pd
from fastapi import FastAPI
from fastapi.testclient import TestClient

from mapmover.caller_identity import CONFIDENCE_VERIFIED, KIND_ACCOUNT, CallerIdentity
from mapmover.mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError
from mapmover.runtime.reference_exchange import (
    get_geometry_availability,
    get_geometry_references,
    geography_detail,
    load_geometry_catalog,
    list_reference_systems,
    read_geometry_catalog,
)
from mapmover.runtime.geometry_tool_jobs import estimate_conversion_job
from mapmover.routes.mcp import (
    _geometry_lineage_analytics_metadata,
    _shape_resolve_point_payload,
    _jsonrpc_response,
    _tool_rate_limit_for_tier,
    _tool_result,
    router as mcp_router,
)
from mcp_surface_shared import build_tool_definitions


_RETAINED_INTERNAL_GEOMETRY_TOOLS = frozenset({
    "resolve_loc_id_scope",
    "estimate_geometry_package",
    "create_geometry_export",
    "estimate_conversion_job",
    "create_conversion_job",
    "get_job_status",
})


def _mcp_call(client: TestClient, method: str, params: dict | None = None, *, path: str = "/mcp/geography", headers: dict | None = None) -> dict:
    response = client.post(
        path,
        headers=headers or {},
        json={"jsonrpc": "2.0", "id": "test-1", "method": method, "params": params or {}},
    )
    assert response.status_code == 200, response.text
    return response.json()


def _tool_call(client: TestClient, name: str, arguments: dict | None = None, *, path: str = "/mcp/geography", headers: dict | None = None) -> dict:
    if name in _RETAINED_INTERNAL_GEOMETRY_TOOLS:
        # These contracts remain implemented for future builder work, but are
        # deliberately absent from every public MCP facade. Exercise dispatch
        # through an explicit internal-only harness so implementation coverage
        # cannot be mistaken for public distribution.
        definition = next(
            item for item in build_tool_definitions(include_paused=True)
            if item["name"] == name
        )
        with (
            mock.patch("mapmover.routes.mcp._tool_definition", return_value=definition),
            mock.patch("mapmover.routes.mcp._tool_allowed_for_facade", return_value=True),
        ):
            envelope = _mcp_call(
                client,
                "tools/call",
                {"name": name, "arguments": arguments or {}},
                path=path,
                headers=headers,
            )
    else:
        envelope = _mcp_call(
            client,
            "tools/call",
            {"name": name, "arguments": arguments or {}},
            path=path,
            headers=headers,
        )
    return envelope["result"]["structuredContent"]


class McpReferenceExchangeToolsTests(unittest.TestCase):
    def test_point_defaults_to_global_and_requires_marine_family(self) -> None:
        with mock.patch("mapmover.runtime.global_admin0_query.resolve_global_scope_points") as global_route, \
             mock.patch("mapmover.runtime.marine_geometry.resolve_marine_family_points") as marine_route:
            global_route.return_value = [{"point": {"lat": 35, "lon": -130},
                                          "matched": {"loc_id": "USA", "admin_level": 0},
                                          "stack": [{"loc_id": "USA", "admin_level": 0},
                                                    {"loc_id": "USA-CA", "admin_level": 1}],
                                          "deep_scope_loc_id": "USA-CA"}]
            default_scope = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130,
            })
            wrong_default_family = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130, "family": "high_seas",
            })
            missing_family = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130, "scope_id": "MARINE",
            })
            wrong_family = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130, "scope_id": "GLOBAL", "family": "water_body",
            })
            missing_water_kind = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130, "scope_id": "MARINE", "family": "water_body",
            })
            broad_family = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130, "scope_id": "MARINE", "family": "marine_jurisdiction",
            })
        self.assertEqual(default_scope["matched"]["loc_id"], "USA")
        self.assertEqual(default_scope["deep_scope_loc_id"], "USA-CA")
        self.assertEqual(wrong_default_family["error"]["code"], "invalid_point_family")
        self.assertEqual(missing_family["error"]["code"], "point_family_required")
        self.assertEqual(wrong_family["error"]["code"], "invalid_point_family")
        self.assertEqual(missing_water_kind["family"], "water_body")
        self.assertEqual(broad_family["error"]["code"], "invalid_point_family")
        global_route.assert_called_once()
        marine_route.assert_called_once()

    def test_global_point_does_not_search_marine(self) -> None:
        with mock.patch("mapmover.runtime.marine_geometry.resolve_marine_family_points") as marine_route:
            result = _tool_call(self.client, "resolve_point", {
                "lat": 35, "lon": -130, "scope_id": "GLOBAL", "family": "administrative",
            })
        self.assertEqual(result["error"]["code"], "no_point_overlap")
        marine_route.assert_not_called()

    def test_default_point_batch_uses_global_route_only(self) -> None:
        raw = {"matched": {"loc_id": "USA-TX", "admin_level": 1},
               "stack": [{"loc_id": "USA", "admin_level": 0},
                         {"loc_id": "USA-TX", "admin_level": 1}],
               "deep_scope_loc_id": "USA-TX"}
        with (
            mock.patch("mapmover.runtime.global_admin0_query.resolve_global_scope_points",
                       return_value=[raw, raw]) as global_route,
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations") as country_route,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(self.client, "resolve_point", {
                "points": [{"lat": 30.0, "lon": -97.0}, {"lat": 31.0, "lon": -98.0}],
            })
        self.assertEqual(len(payload["results"]), 2)
        self.assertEqual(payload["results"][0]["deep_scope_loc_id"], "USA-TX")
        global_route.assert_called_once()
        country_route.assert_not_called()

    def test_marine_point_selects_one_family(self) -> None:
        result = _tool_call(self.client, "resolve_point", {
            "lat": 35, "lon": -130, "scope_id": "MARINE", "family": "maritime_zone",
        })
        self.assertEqual(result["family"], "maritime_zone")
        self.assertEqual(result["family_result"]["status"], "matched")
        self.assertEqual(result["family_result"]["matches"][0]["family"], "maritime_zone")
        self.assertNotIn("shallow_loc_id", result)

    def test_global_point_advertises_published_deeper_country_scope(self) -> None:
        result = _shape_resolve_point_payload({
            "point": {"lat": 52.52, "lon": 13.405},
            "country": {"loc_id": "DEU", "name": "Germany"},
            "matched": {"loc_id": "DEU-GLOBAL-2", "admin_level": 2},
            "query_layout": "global_admin0_2_baseline",
            "deeper_available": False,
        }, "test")
        self.assertFalse(result["deeper_available"])
        self.assertEqual(result["deeper_country_scope"]["scope_id"], "DEU")
        self.assertEqual(result["deeper_country_scope"]["next_call"]["arguments"],
                         {"scope_id": "DEU", "family": "administrative",
                          "lat": 52.52, "lon": 13.405})

    def test_geometry_lineage_analytics_is_bounded_and_material_specific(self) -> None:
        metadata = _geometry_lineage_analytics_metadata({
            "items": [
                {"lineage": {
                    "source_ids": ["authority_a", "authority_b"],
                    "material_id": "bank_a",
                    "bank_id": "bank_a",
                    "release_id": "country_geometry_1_2_3",
                }},
                {"crosswalk": {
                    "crosswalk_id": "admin_to_watershed",
                    "lineage": {
                        "source_id": "authority_c",
                        "material_id": "admin_to_watershed",
                    },
                }},
            ],
        })

        self.assertEqual(
            metadata["source_ids"], ["authority_a", "authority_b", "authority_c"],
        )
        self.assertEqual(metadata["bank_ids"], ["bank_a"])
        self.assertEqual(
            metadata["material_ids"], ["admin_to_watershed", "bank_a"],
        )
        self.assertEqual(metadata["crosswalk_ids"], ["admin_to_watershed"])
        self.assertEqual(metadata["lineage_source_count"], 3)
        self.assertEqual(metadata["lineage_material_count"], 2)

    def setUp(self) -> None:
        self._rate_limit_env = mock.patch.dict(
            "os.environ", {"MCP_LIVE_TOOL_RATE_LIMIT": "10000"}, clear=False
        )
        self._rate_limit_env.start()
        self.addCleanup(self._rate_limit_env.stop)
        app = FastAPI()
        self.analytics_state: dict[str, object] = {}

        @app.middleware("http")
        async def capture_analytics_state(request, call_next):
            response = await call_next(request)
            self.analytics_state = {
                "error_code": getattr(request.state, "analytics_error_code", None),
                "concurrency_rejected": getattr(request.state, "analytics_concurrency_rejected", False),
                "metadata": getattr(request.state, "analytics_metadata", {}),
            }
            return response

        app.include_router(mcp_router)
        self.client = TestClient(app)

    def test_unknown_free_data_pack_is_not_a_payment_error(self) -> None:
        envelope = _mcp_call(self.client, "tools/call", {"name": "get_data",
            "arguments": {"pack_id": "nonexistent_pack_123", "metrics": ["value"], "filters": {}}},
            path="/mcp/free")
        payload = envelope["result"]["structuredContent"]
        self.assertEqual(payload["error"]["code"], "pack_not_found")
        self.assertIn("nonexistent_pack_123", payload["error"]["message"])

        envelope = _mcp_call(self.client, "tools/call", {"name": "get_pack",
                             "arguments": {"pack_id": "nonexistent_pack_123"}})
        result = envelope["result"]
        self.assertTrue(result["isError"])
        self.assertEqual(result["structuredContent"]["error"]["code"], "pack_not_found")
        visible_error = json.loads(result["content"][0]["text"])
        self.assertEqual(visible_error["code"], "pack_not_found")
        self.assertIn("nonexistent_pack_123", visible_error["message"])

    def test_get_pack_success_uses_bounded_worker(self) -> None:
        selected_pack = {"pack_id": "example_pack", "pack_name": "Example pack",
                         "source_ids": [], "sources": [], "paid_data_calls": False}
        with mock.patch("mapmover.routes.mcp.load_api_pack_detail", return_value=selected_pack) as loader:
            envelope = _mcp_call(self.client, "tools/call", {"name": "get_pack",
                "arguments": {"pack_id": "example_pack"}})
        result = envelope["result"]
        self.assertFalse(result.get("isError", False))
        self.assertEqual(result["structuredContent"]["pack_id"], "example_pack")
        loader.assert_called_once_with("example_pack", hydrate_source_metadata=True)

    def test_get_pack_capacity_is_structured(self) -> None:
        from mapmover.mcp_execution import MCPExecutionCapacityError

        with mock.patch("mapmover.routes.mcp.run_mcp_blocking",
                        side_effect=MCPExecutionCapacityError("worker pool busy")):
            envelope = _mcp_call(self.client, "tools/call", {"name": "get_pack",
                "arguments": {"pack_id": "nonexistent_pack_123"}})
        result = envelope["result"]
        self.assertTrue(result["isError"])
        self.assertEqual(result["structuredContent"]["error"]["code"], "mcp_execution_capacity")
        self.assertEqual(result["structuredContent"]["retry_after"], 2)

    def test_rate_limit_is_visible_mcp_error(self) -> None:
        with (mock.patch("mapmover.routes.mcp.is_local_loopback_request", return_value=False),
              mock.patch("mapmover.routes.mcp._trusted_artifact_access", return_value=(None, None)),
              mock.patch("mapmover.routes.mcp.rate_limiter.check", return_value=(False, 27))):
            response = self.client.post("/mcp/geography", json={"jsonrpc": "2.0", "id": "rate-test",
                "method": "tools/call", "params": {"name": "get_catalog", "arguments": {"catalog": "geometry"}}})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["error"]["data"]["code"], "tool_rate_limit")
        self.assertEqual(response.json()["error"]["data"]["retry_after"], 27)
        self.assertEqual(response.headers["Retry-After"], "27")

        envelope = _mcp_call(self.client, "tools/list")
        tool_names = {tool["name"] for tool in envelope["result"]["tools"]}

        self.assertNotIn("how_geometry_works", tool_names)
        self.assertIn("get_tool_help", tool_names)
        self.assertIn("get_catalog", tool_names)
        self.assertIn("get_pack", tool_names)
        self.assertIn("identify_dataset_geography", tool_names)
        self.assertIn("identify_reference_system", tool_names)
        self.assertNotIn("list_reference_systems", tool_names)
        self.assertNotIn("read_geometry_catalog", tool_names)
        self.assertNotIn("resolve_reference", tool_names)
        self.assertIn("convert_reference", tool_names)
        self.assertIn("compare_geographies", tool_names)
        self.assertNotIn("check_geometry", tool_names)
        self.assertIn("get_shape", tool_names)
        self.assertIn("compare_geographies", tool_names)
        self.assertIn("resolve_point", tool_names)
        self.assertIn("resolve_deep_point", tool_names)
        self.assertIn("get_loc_id_info", tool_names)
        self.assertTrue(_RETAINED_INTERNAL_GEOMETRY_TOOLS.isdisjoint(tool_names))
        self.assertNotIn("check_geometries", tool_names)
        self.assertNotIn("loc_id_references", tool_names)
        self.assertNotIn("get_boundary", tool_names)
        self.assertNotIn("loc_id_hierarchy", tool_names)
        self.assertNotIn("family_to_admin", tool_names)
        self.assertNotIn("admin_to_family", tool_names)
        catalog_tool = next(
            tool for tool in envelope["result"]["tools"]
            if tool["name"] == "get_catalog"
        )
        self.assertEqual(catalog_tool["inputSchema"]["properties"]["catalog"]["enum"], ["data", "geometry"])

    def test_loc_id_info_returns_only_direct_graph_connections(self) -> None:
        edges = [
            {"relationship_id": "water-1", "source_loc_id": "CAN-WATER-1", "target_loc_id": "CAN-BC",
             "source_family": "watershed", "target_family": "admin_1", "relationship_type": "official_membership"},
            {"relationship_id": "forest-1", "source_loc_id": "CAN-FOREST-1", "target_loc_id": "CAN-BC",
             "source_family": "forest", "target_family": "admin_1", "relationship_type": "strict_parent"},
        ]
        with (
            mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
            mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[
                {"loc_id": "CAN-BC", "name": "British Columbia", "family": "admin_1",
                 "parent_loc_id": "CAN"},
            ]) as identities,
            mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=edges) as relationships,
            mock.patch("mapmover.data_loading._load_agent_api_catalog", side_effect=AssertionError("data catalog read")),
            mock.patch("mapmover.runtime.reference_exchange.loc_id_references", side_effect=AssertionError("external reference read")),
        ):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN-BC"})
        identities.assert_called_once_with(["CAN-BC"], require_route=True)
        relationships.assert_called_once_with("CAN-BC", limit=256, stable_order=True)
        self.assertEqual(payload["connection_count"], 2)
        self.assertEqual({row["loc_id"] for row in payload["connections"]}, {"CAN-WATER-1", "CAN-FOREST-1"})
        self.assertFalse(payload["has_more"])
        self.assertEqual(payload["parent_id"], "CAN")
        self.assertNotIn("availability", payload)
        self.assertNotIn("references", payload)

    def test_measured_graph_intersection_is_an_overlap_not_adjacency(self) -> None:
        from mapmover.runtime.loc_id_graph_info import _connection

        edge = {"source_loc_id": "CAN-NS-ECO-1", "target_loc_id": "CAN-NS-1209",
                "source_family": "ecological_region", "target_family": "admin_2",
                "intersection_area": 25.0, "source_area_share": 0.2,
                "target_area_share": 0.1, "relationship_vintage": "statcan_2021_reference_graph"}
        result = _connection(edge, "CAN-NS-1209")
        self.assertEqual(result["relationship_type"], "spatial_overlap")
        self.assertEqual(result["relationship_kind"], "overlaps")
        self.assertEqual(result["overlap_evidence"]["source_area_share"], 0.2)
        self.assertIsNone(result["authority"])
        self.assertIsNone(result["valid_from"])

    def test_overview_lists_full_facade_and_access_path(self) -> None:
        from mcp_tool_help_shared import topic_help_payload

        tool_names = [item["name"] for item in build_tool_definitions()]
        payload = topic_help_payload("overview", available_tool_names=tool_names)
        self.assertEqual(set(payload["available_tools"]), set(tool_names))
        self.assertIn("account_url", payload["access_overview"])
        self.assertIn("rate_limits", payload["access_overview"])
        self.assertIn("10 calls per minute per tool", payload["access_overview"]["rate_limits"])
        self.assertEqual(payload["access_overview"]["free_data_row_limit"], 100)
        definition = next(item for item in build_tool_definitions() if item["name"] == "get_loc_id_info")
        self.assertIn("connection_offset", definition["inputSchema"]["properties"])
        self.assertIn("min_overlap_share", definition["inputSchema"]["properties"])
        self.assertIn("next_connection_offset", definition["description"])

    def test_connection_priority_puts_hierarchy_and_large_overlaps_first(self) -> None:
        from mapmover.runtime.loc_id_graph_info import _connection_priority

        canonical = "CAN-NS-1209"
        edges = [
            {"source_loc_id": "CAN-NS-SLIVER", "target_loc_id": canonical,
             "relationship_type": "spatial_overlap", "target_area_share": 0.000001},
            {"source_loc_id": "CAN-NS-METRO", "target_loc_id": canonical,
             "relationship_type": "spatial_overlap", "target_area_share": 0.55},
            {"source_loc_id": canonical, "target_loc_id": "CAN-NS",
             "relationship_type": "strict_parent"},
            {"source_loc_id": "CAN-NS-1209-034", "target_loc_id": canonical,
             "relationship_type": "strict_parent"},
        ]
        ordered = sorted(edges, key=lambda edge: _connection_priority(edge, canonical))
        self.assertEqual([edge["source_loc_id"] for edge in ordered],
                         [canonical, "CAN-NS-METRO", "CAN-NS-SLIVER", "CAN-NS-1209-034"])

    def test_connection_group_choices_keep_edge_classes_separate(self) -> None:
        from mapmover.runtime.loc_id_graph_info import _edge_in_connection_group

        canonical = "CAN-BC-5915"
        parent = {"source_loc_id": canonical, "target_loc_id": "CAN-BC",
                  "relationship_type": "strict_parent"}
        child = {"source_loc_id": "CAN-BC-5915-022", "target_loc_id": canonical,
                 "relationship_type": "strict_parent"}
        overlap = {"source_loc_id": "CAN-BC-METRO", "target_loc_id": canonical,
                   "relationship_type": "spatial_overlap", "target_area_share": 0.8}
        edges = [parent, child, overlap]
        for group, expected in (("parent", [parent]), ("children", [child]),
                                ("overlaps", [overlap]), ("all", edges)):
            self.assertEqual([edge for edge in edges if _edge_in_connection_group(edge, canonical, group)], expected)
        definition = next(item for item in build_tool_definitions() if item["name"] == "get_loc_id_info")
        self.assertEqual(definition["inputSchema"]["properties"]["connection_group"]["enum"],
                         ["all", "parent", "children", "overlaps"])

    def test_seasonal_timezone_pair_groups_without_losing_ids(self) -> None:
        from mapmover.runtime.loc_id_graph_info import _collapse_seasonal_time_zone_edges, _connection

        canonical = "CAN-BC-5915"
        edges = [
            {"source_loc_id": f"CAN-BC-TIMEZONE-{code}", "target_loc_id": canonical,
             "relationship_type": "spatial_overlap", "intersection_area": 10.0,
             "target_area_share": 1.0, "source_area_share": 0.5}
            for code in ("PDT", "PST")
        ]
        grouped = _collapse_seasonal_time_zone_edges(edges, canonical)
        self.assertEqual(len(grouped), 1)
        connection = _connection(grouped[0], canonical)
        self.assertTrue(connection["time_zone_connection_group"])
        self.assertEqual({row["loc_id"] for row in connection["time_zone_variants"]},
                         {"CAN-BC-TIMEZONE-PDT", "CAN-BC-TIMEZONE-PST"})
        self.assertIn("does not select a date", connection["time_zone_note"])
        edges[1]["target_area_share"] = 0.5
        self.assertEqual(len(_collapse_seasonal_time_zone_edges(edges, canonical)), 2)

    def test_repeated_child_editions_are_shared_once_per_page(self) -> None:
        from mapmover.runtime.loc_id_graph_info import _share_repeated_child_edition_evidence

        rows = [
            {"loc_id": f"CAN-BC-5915-{index:03d}", "relationship_kind": "contains",
             "source_years": [2020, 2021, 2025],
             "relationship_vintages": ["statcan_2020", "statcan_2021", "statcan_2025"]}
            for index in range(4)
        ]
        shared = _share_repeated_child_edition_evidence(rows)
        self.assertEqual(len(shared), 1)
        self.assertEqual(next(iter(shared.values()))["source_years"], [2020, 2021, 2025])
        self.assertTrue(all("source_years" not in row and row["edition_evidence_ref"] in shared for row in rows))

    def test_loc_id_info_caps_country_connections(self) -> None:
        edges = [{"source_loc_id": f"CAN-CHILD-{index}", "target_loc_id": "CAN",
                  "source_family": "admin_1", "relationship_type": "strict_parent"} for index in range(51)]
        with (
            mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
            mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": "CAN", "name": "Canada"}]),
            mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=edges),
        ):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN"})
        self.assertEqual(payload["connection_count"], 50)
        self.assertTrue(payload["has_more"])
        self.assertEqual(payload["connection_limit"], 50)
        self.assertEqual(payload["next_connection_offset"], 50)
        with (
            mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
            mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": "CAN", "name": "Canada"}]),
            mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=edges) as relationships,
        ):
            second = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN", "connection_offset": 50})
        relationships.assert_called_once_with("CAN", limit=256, stable_order=True)
        self.assertEqual(second["connection_count"], 1)
        self.assertEqual(second["connection_offset"], 50)
        self.assertIsNone(second["next_connection_offset"])
        self.assertFalse(second["has_more"])
        self.assertEqual(second["connections"][0]["relationship_kind"], "contains")

    def test_loc_id_info_numeric_string_offset_and_published_schema(self) -> None:
        definition = next(item for item in build_tool_definitions() if item["name"] == "get_loc_id_info")
        choices = definition["inputSchema"]["properties"]["connection_offset"]["anyOf"]
        self.assertEqual({choice["type"] for choice in choices}, {"integer", "string"})
        edges = [{"source_loc_id": f"CAN-CHILD-{index}", "target_loc_id": "CAN",
                  "source_family": "admin_1", "relationship_type": "strict_parent"} for index in range(51)]
        with (mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
              mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": "CAN", "name": "Canada"}]),
              mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=edges)):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN", "connection_offset": "50"})
        self.assertEqual(payload["connection_offset"], 50)
        self.assertEqual(payload["connection_count"], 1)
        for invalid in ("50.0", "-1", "10001", True):
            with self.subTest(invalid=invalid):
                envelope = _mcp_call(self.client, "tools/call", {"name": "get_loc_id_info",
                            "arguments": {"loc_id": "CAN", "connection_offset": invalid}})
                self.assertEqual(envelope["error"]["code"], -32602)

    def test_loc_id_info_collapses_temporal_parent_before_paging(self) -> None:
        edges = [{"source_loc_id": "CAN-NS-1209", "target_loc_id": "CAN-NS",
                  "source_family": "admin_2", "target_family": "admin_1",
                  "relationship_type": "strict_parent", "relationship_subtype": "admin_spine_parent",
                  "relationship_vintage": f"statcan_{year}",
                  "valid_from": f"{year}-01-01", "valid_to": f"{year+1}-01-01"}
                 for year in range(2006, 2025)]
        edges += [{"source_loc_id": "CAN-NB-TIMEZONE-ADT", "target_loc_id": "CAN-NS-1209",
                   "source_family": "time_zone", "target_family": "admin_2",
                   "intersection_area": 1.0}]
        with (mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
              mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": "CAN-NS-1209", "name": "Halifax"}]),
              mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=edges)):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN-NS-1209"})
        self.assertEqual(payload["connection_count"], 2)
        self.assertEqual(payload["connections"][0]["source_years"], list(range(2006, 2025)))
        self.assertEqual(len(payload["connections"][0]["validity_windows"]), 19)
        self.assertEqual(payload["connections"][1]["relationship_kind"], "overlaps")
        self.assertIn("identifier_scope_note", payload["connections"][1])
        self.assertIn("daylight and standard", payload["connections"][1]["time_zone_note"])

    def test_loc_id_info_can_hide_measured_overlap_slivers(self) -> None:
        definition = next(item for item in build_tool_definitions() if item["name"] == "get_loc_id_info")
        choices = definition["inputSchema"]["properties"]["min_overlap_share"]["anyOf"]
        self.assertEqual({choice["type"] for choice in choices}, {"number", "string"})
        edges = [
            {"source_loc_id": "CAN-NS-1209", "target_loc_id": "CAN-NS",
             "relationship_type": "strict_parent", "relationship_vintage": "admin_source_2025"},
            {"source_loc_id": "CAN-NS-SLIVER", "target_loc_id": "CAN-NS-1209",
             "relationship_type": "spatial_overlap", "intersection_area": 9000.0,
             "source_area_share": 0.9, "target_area_share": 0.0000012},
            {"source_loc_id": "CAN-NS-HEALTH", "target_loc_id": "CAN-NS-1209",
             "relationship_type": "spatial_overlap", "intersection_area": 100000.0,
             "source_area_share": 0.6, "target_area_share": 0.05},
            {"source_loc_id": "CAN-NS-UNKNOWN", "target_loc_id": "CAN-NS-1209",
             "relationship_type": "spatial_overlap"},
        ]
        with (mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
              mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": "CAN-NS-1209", "name": "Halifax"}]),
              mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=edges)):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN-NS-1209", "min_overlap_share": "0.001"})
        self.assertEqual(payload["min_overlap_share"], 0.001)
        self.assertEqual([row["loc_id"] for row in payload["connections"]],
                         ["CAN-NS", "CAN-NS-HEALTH", "CAN-NS-UNKNOWN"])
        self.assertEqual(payload["overlap_filter_basis"], "share_of_queried_place")
        self.assertTrue(payload["unmeasured_overlaps_retained"])
        self.assertIn("does not provide exact relationship validity dates", payload["connections"][0]["temporal_evidence_note"])
        for invalid in ("nan", "inf", "-0.01", "1.1", True):
            with self.subTest(invalid=invalid):
                envelope = _mcp_call(self.client, "tools/call", {"name": "get_loc_id_info",
                                    "arguments": {"loc_id": "CAN-NS-1209", "min_overlap_share": invalid}})
                self.assertEqual(envelope["error"]["code"], -32602)

    def test_loc_id_info_alias_and_missing_identity(self) -> None:
        alias = "CAN-PUBLIC-PLACE"
        target = "CAN-BC-PLACE-1"
        with (
            mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={
                alias: [{"loc_id": target}],
            }),
            mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": target, "name": "Place"}]),
            mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", return_value=[]),
        ):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_ids": [alias, "CAN-MISSING"]})
        self.assertEqual(payload["results"][0]["loc_id"], target)
        self.assertEqual(payload["results"][0]["requested_loc_id"], alias)
        self.assertEqual(payload["results"][1]["error"]["code"], "not_found")

    def test_loc_id_info_invalid_selected_relationship_route_fails_closed(self) -> None:
        with (
            mock.patch("mapmover.runtime.loc_id_graph_info.indexed_public_alias_candidates", return_value={}),
            mock.patch("mapmover.runtime.loc_id_graph_info.identities", return_value=[{"loc_id": "CAN-BC"}]),
            mock.patch("mapmover.runtime.loc_id_graph_info.relationships_for_loc_id", side_effect=RuntimeError(
                'Referenced column "source_loc_id" not found in FROM clause!'
            )),
        ):
            payload = _tool_call(self.client, "get_loc_id_info", {"loc_id": "CAN-BC"})
        self.assertEqual(payload["error"]["code"], "reference_route_unavailable")
        self.assertIn("graph release/index needs repair", payload["error"]["message"])

    def test_loc_id_info_rejects_old_selectors(self) -> None:
        for arguments in ({"loc_id": "CAN-BC", "include_references": True},
                          {"loc_id": "CAN-BC", "as_of": "2020"},
                          {"loc_id": "CAN-BC", "loc_ids": ["CAN-BC"]}):
            with self.subTest(arguments=arguments):
                envelope = _mcp_call(self.client, "tools/call", {"name": "get_loc_id_info", "arguments": arguments})
                self.assertEqual(envelope["error"]["code"], -32602)

    def test_dataset_geography_tool_selects_column_without_binding(self) -> None:
        payload = _tool_call(
            self.client,
            "identify_dataset_geography",
            {
                "columns": [
                    {"name": "municipality_code", "values": ["1200013", "1200054"], "nonempty_count": 2},
                    {"name": "population", "values": ["4567", "8910"], "nonempty_count": 2},
                ],
                "dataset_context": {"file_name": "brazil.csv", "row_count": 2},
            },
        )

        selected = payload["candidates"][0]
        self.assertEqual(selected["header"], "municipality_code")
        self.assertEqual(selected["catalog"]["status"], "not_checked")
        self.assertIsNone(selected["catalog"]["recommended_binding"])

    def test_dataset_geography_ignores_disconnect_monitor_taskgroup_failure(self) -> None:
        columns = [
            {"name": "trail_name", "values": ["A", "B"], "nonempty_count": 2},
            {
                "name": "latitude",
                "values": ["38.9", "39.1"],
                "aligned_values": ["38.9", "39.1"],
                "nonempty_count": 2,
            },
            {
                "name": "longitude",
                "values": ["-77.0", "-77.2"],
                "aligned_values": ["-77.0", "-77.2"],
                "nonempty_count": 2,
            },
        ]
        taskgroup_error = ExceptionGroup(
            "unhandled errors in a TaskGroup",
            [RuntimeError("receive stream unavailable")],
        )

        with mock.patch(
            "starlette.requests.Request.is_disconnected",
            mock.AsyncMock(side_effect=taskgroup_error),
        ):
            payload = _tool_call(
                self.client,
                "identify_dataset_geography",
                {
                    "columns": columns,
                    "dataset_context": {"file_name": "hiking.csv", "row_count": 2},
                },
            )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["status"], "matched")
        self.assertEqual(payload["candidates"][0]["kind"], "coordinates")
        self.assertEqual(
            payload["candidates"][0]["columns"],
            ["latitude", "longitude"],
        )

    def test_geography_facade_has_coordinated_registry_identity(self) -> None:
        envelope = _mcp_call(
            self.client,
            "initialize",
            {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "release-test", "version": "0.1.0"}},
        )

        self.assertEqual(envelope["result"]["serverInfo"]["name"], "com.daedalmap/geography")
        self.assertEqual(envelope["result"]["serverInfo"]["version"], "1.6.3")
        instructions = envelope["result"]["instructions"]
        self.assertIn("When the only place input is coordinates, call resolve_point first", instructions)
        self.assertIn("Use the returned deep_scope_loc_id as shallow_loc_id", instructions)
        self.assertIn("use convert_reference for scoped names or outside identifiers", instructions)
        self.assertIn("identify_dataset_geography", instructions)
        self.assertIn("identify_reference_system", instructions)
        self.assertIn("These identification tools prepare a binding", instructions)
        self.assertIn("Keep all relevant returned loc_ids", instructions)

    def test_browser_mcp_metadata_is_bounded_and_reaches_usage_analytics(self) -> None:
        caller = CallerIdentity(
            kind=KIND_ACCOUNT,
            identifier="test-account",
            confidence=CONFIDENCE_VERIFIED,
            auth_user_id="test-account",
        )
        with mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock, mock.patch(
            "mapmover.routes.mcp.request_caller_identity", return_value=caller
        ):
            envelope = _mcp_call(
                self.client,
                "tools/call",
                {
                    "name": "get_tool_help",
                    "arguments": {"topic": "geometry"},
                    "_meta": {
                        "com.daedalmap/analytics": {
                            "surface": "try_dataset",
                            "visitor_id": "v1.0123456789abcdef",
                            "first_touch_source": "newsletter",
                            "ignored_authority": "never-trusted",
                        }
                    },
                },
            )

        self.assertIn("result", envelope)
        metadata = analytics_mock.call_args.kwargs["metadata"]
        self.assertEqual(metadata["surface"], "try_dataset")
        self.assertEqual(metadata["visitor_id"], "v1.0123456789abcdef")
        self.assertEqual(metadata["first_touch_source"], "newsletter")
        self.assertNotIn("ignored_authority", metadata)
        self.assertEqual(analytics_mock.call_args.kwargs["caller_kind"], KIND_ACCOUNT)
        self.assertEqual(analytics_mock.call_args.kwargs["caller_binding"], "account:test-account")
        self.assertEqual(analytics_mock.call_args.kwargs["caller_confidence"], CONFIDENCE_VERIFIED)
        self.assertEqual(analytics_mock.call_args.kwargs["auth_user_id"], "test-account")

    def test_large_structured_tool_result_summarizes_text_copy(self) -> None:
        payload = {
            "request_id": "large-shape-test",
            "ok": True,
            "results": [{"loc_id": "USA-AK-063", "geometry": "x" * 200}],
        }

        with mock.patch.dict("os.environ", {"MCP_TOOL_TEXT_INLINE_MAX_BYTES": "100"}):
            result = _tool_result(payload)

        self.assertEqual(result["structuredContent"]["request_id"], "large-shape-test")
        text = result["content"][0]["text"]
        self.assertIn("Structured MCP result", text)
        self.assertIn("structuredContent", text)
        self.assertNotIn("x" * 200, text)

    def test_pack_sized_tool_result_keeps_metadata_only_in_structured_content(self) -> None:
        payload = {"pack_id": "world_bank_wdi", "metric_ids": [f"metric_{index:04d}" for index in range(1200)]}

        result = _tool_result(payload, structured_only=True)

        self.assertEqual(result["structuredContent"]["metric_ids"], payload["metric_ids"])
        self.assertEqual(result["content"], [])

    def test_invalid_input_keeps_short_help_guidance(self) -> None:
        result = _tool_result({"error": {"code": "invalid_time", "message": "Invalid time"}}, is_error=True)

        self.assertEqual(result["structuredContent"]["error"]["message"], "Invalid time")
        self.assertEqual(result["structuredContent"]["guidance"], {
            "action": "correct_call_then_retry",
            "message": "See get_tool_help for valid arguments.",
            "help_tool": "get_tool_help",
        })

    def test_non_finite_numbers_do_not_break_the_tool_result(self) -> None:
        # Geometry banks carry rows with no measured centroid or bbox. Those
        # arrive as NaN, and Starlette renders with allow_nan=False, so an
        # unsanitized payload returned a 500 instead of the row.
        payload = {
            "request_id": "nan-test",
            "name": "Australian Capital Territory",
            "centroid": {"lon": float("nan"), "lat": float("nan")},
            "bbox": [float("nan"), 1.5, float("inf"), float("-inf")],
            "rows": [{"area": float("nan")}, {"area": 2.5}],
            "children_count": 9,
        }

        result = _tool_result(payload)
        structured = result["structuredContent"]

        self.assertIsNone(structured["centroid"]["lon"])
        self.assertIsNone(structured["centroid"]["lat"])
        self.assertEqual(structured["bbox"], [None, 1.5, None, None])
        self.assertEqual(structured["rows"], [{"area": None}, {"area": 2.5}])
        self.assertEqual(structured["name"], "Australian Capital Territory")
        self.assertEqual(structured["children_count"], 9)
        # Both copies must survive a strict parser.
        json.loads(json.dumps(structured, allow_nan=False))
        json.loads(result["content"][0]["text"])

    def test_jsonrpc_envelope_renders_non_finite_numbers(self) -> None:
        response = _jsonrpc_response(_tool_result({"bbox": [float("nan")]}), "test-1")

        decoded = json.loads(response.body)

        self.assertEqual(decoded["result"]["structuredContent"]["bbox"], [None])

    def test_tool_result_serializes_graph_and_geometry_dates(self) -> None:
        result = _tool_result({
            "valid_from": pd.Timestamp("2020-01-01"),
            "valid_to": pd.NaT,
            "resolved_from_public_alias": True,
            "rows": [{"source_vintage": date(2025, 6, 1),
                      "observed_at": datetime(2026, 10, 11, 12, 30)}],
        })

        structured = result["structuredContent"]
        self.assertEqual(structured["valid_from"], "2020-01-01T00:00:00")
        self.assertIsNone(structured["valid_to"])
        self.assertIs(structured["resolved_from_public_alias"], True)
        self.assertEqual(structured["rows"][0]["source_vintage"], "2025-06-01")
        self.assertEqual(structured["rows"][0]["observed_at"], "2026-10-11T12:30:00")
        self.assertEqual(json.loads(result["content"][0]["text"]), structured)

    def test_geometry_topic_help_explains_workflows_and_per_tool_help(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock:
            payload = _tool_call(
                self.client,
                "get_tool_help",
                {"topic": "geometry", "question": "How do I match an uploaded Census dataset?"},
            )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["help_topic"], "geometry")
        self.assertEqual(payload["interaction_contract"]["per_tool_help"]["tool"], "get_tool_help")
        workflow_names = {workflow["name"] for workflow in payload["workflows"]}
        self.assertIn("known_or_suspected_dataset_identifiers", workflow_names)
        self.assertIn("partitioned_deep_points_across_multiple_regions", workflow_names)
        self.assertIn("known_loc_ids_to_shapes", workflow_names)
        self.assertNotIn("shapes_and_exports", workflow_names)
        self.assertEqual(payload["start_here"][0]["tool"], "get_catalog")
        self.assertEqual(payload["start_here"][0]["arguments"], {"catalog": "geometry"})
        self.assertEqual(payload["start_here"][1]["tool"], "get_geography")
        self.assertIn("administrative_spine", payload["concepts"])
        self.assertIn("reference_families", payload["concepts"])
        deep_workflow = next(
            workflow for workflow in payload["workflows"]
            if workflow["name"] == "partitioned_deep_points_across_multiple_regions"
        )
        self.assertIn("one shallow scope and one family per call", deep_workflow["important"])
        self.assertIn("identify_reference_system", payload["available_tools"])
        self.assertNotIn("query_dataset", payload["available_tools"])
        self.assertEqual(analytics_mock.call_args.kwargs["capability_id"], "tool_help_discovery")

    def test_reverse_geocoding_facade_lists_multipurpose_point_tool(self) -> None:
        envelope = _mcp_call(self.client, "tools/list", path="/mcp/reverse-geocoding")
        tool_names = {tool["name"] for tool in envelope["result"]["tools"]}

        self.assertIn("resolve_point", tool_names)
        self.assertIn("resolve_deep_point", tool_names)
        self.assertNotIn("get_boundary", tool_names)

    def test_boundaries_facade_lists_public_geometry_tools_only(self) -> None:
        envelope = _mcp_call(self.client, "tools/list", path="/mcp/boundaries")
        tool_names = {tool["name"] for tool in envelope["result"]["tools"]}

        self.assertNotIn("check_geometry", tool_names)
        self.assertNotIn("check_geometries", tool_names)
        self.assertIn("get_shape", tool_names)
        self.assertNotIn("get_boundary", tool_names)
        self.assertNotIn("resolve_point", tool_names)
        self.assertTrue(_RETAINED_INTERNAL_GEOMETRY_TOOLS.isdisjoint(tool_names))

    def test_resolve_points_tool_accepts_point_batch(self) -> None:
        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [
                {
                    "point": {"lon": point["lon"], "lat": point["lat"]},
                    "matched": {"loc_id": f"TEST-{point['lat']}-{point['lon']}", "iso3": "USA"},
                    "deepest_resolved_loc_id": f"TEST-{point['lat']}-{point['lon']}",
                    "deepest_resolved_admin_level": "admin_2",
                    "stack": [{"loc_id": "USA"}, {"loc_id": f"TEST-{point['lat']}-{point['lon']}"}],
                    "target_admin_level": "admin_2",
                    "deeper_available": True,
                    "available_deeper_admin_levels": ["admin_3"],
                    "query_layout": "admin_0_3_plus_admin_1_deep",
                }
                for point in points
            ]

        with (
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve) as bulk_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative",
                    "request_id": "mcp-bulk-test",
                    "batch_id": "batch-1",
                    "points": [
                        {"row_index": 10, "lon": -123.1, "lat": 49.2},
                        {"row_index": 11, "lon": -122.9, "lat": 49.1},
                    ],
                },
            )

        self.assertEqual(payload["batch_id"], "batch-1")
        bulk_mock.assert_called_once()
        self.assertEqual(payload["point_count"], 2)
        self.assertEqual(payload["resolved_count"], 2)
        self.assertEqual(payload["results"][0]["row_index"], 10)
        self.assertEqual(payload["results"][0]["deepest_resolved_loc_id"], "TEST-49.2--123.1")
        self.assertEqual(payload["results"][0]["resolution_mode"], "latest_available_per_depth")
        self.assertEqual(payload["results"][0]["resolution_schema_version"], "1.0.0")
        self.assertEqual(payload["results"][0]["query_layout"], "admin_0_3_plus_admin_1_deep")
        self.assertIn("join_keys", payload["results"][0])
        self.assertTrue(payload["results"][0]["deeper_available"])
        self.assertEqual(payload["results"][0]["available_deeper_admin_levels"], ["admin_3"])
        self.assertIsNone(bulk_mock.call_args.kwargs["target_admin_level"])
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["capability_id"], "point_lookup")
        self.assertEqual(analytics["pack_id"], "geography_tools")
        self.assertEqual(analytics["source_id"], "resolve_point")
        self.assertEqual(analytics["decision"], "allow")
        self.assertEqual(analytics["payment_rail"], "free")
        self.assertEqual(analytics["row_count"], 2)
        self.assertEqual(analytics["query_granularity"], "bulk_2")
        self.assertEqual(analytics["metadata"]["surface"], "agent_api_mcp")
        self.assertEqual(analytics["metadata"]["event"], "point_lookup")
        self.assertEqual(analytics["metadata"]["tool_mode"], "bulk")
        self.assertEqual(analytics["metadata"]["quantity"], 2)
        self.assertEqual(analytics["metadata"]["batch_id"], "batch-1")
        self.assertEqual(analytics["metadata"]["compute"]["input_count"], 2)
        self.assertEqual(analytics["metadata"]["compute"]["output_count"], 2)
        self.assertIn("point_resolver_ms", analytics["metadata"]["compute"]["stage_ms"])

    def test_worker_capacity_rejection_is_recorded_as_denied_tool_usage(self) -> None:
        with (
            mock.patch(
                "mapmover.routes.mcp.run_mcp_blocking",
                side_effect=MCPExecutionCapacityError("MCP execution capacity is busy"),
            ),
            mock.patch(
                "mapmover.routes.mcp.execution_status",
                return_value={"max_workers": 2, "active_workers": 2, "default_timeout_seconds": 120},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative",
                    "request_id": "capacity-test",
                    "points": [
                        {"lon": -123.1, "lat": 49.2},
                        {"lon": -122.9, "lat": 49.1},
                    ],
                },
            )

        self.assertEqual(payload["error"]["code"], "mcp_execution_capacity")
        self.assertEqual(payload["retry_after"], 2)
        self.assertEqual(payload["guidance"]["action"], "wait_then_retry")
        self.assertIn("retry the same call", payload["guidance"]["message"])
        self.assertEqual(payload["clarification"]["reason"], "server_busy")
        self.assertEqual(self.analytics_state["error_code"], "mcp_execution_capacity")
        self.assertTrue(self.analytics_state["concurrency_rejected"])
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["source_id"], "resolve_point")
        self.assertEqual(analytics["capability_id"], "point_lookup")
        self.assertEqual(analytics["decision"], "deny")
        self.assertEqual(analytics["error_code"], "mcp_execution_capacity")
        self.assertEqual(analytics["row_count"], 0)
        self.assertEqual(analytics["query_granularity"], "bulk_2")
        self.assertEqual(analytics["metadata"]["execution_layer"], "worker_pool")
        self.assertEqual(analytics["metadata"]["execution_failure_kind"], "capacity")
        self.assertEqual(analytics["metadata"]["execution_active_workers"], 2)
        self.assertEqual(analytics["metadata"]["execution_max_workers"], 2)
        self.assertNotIn("execution_timeout_seconds", {
            key: value for key, value in analytics["metadata"].items() if value is not None
        })

    def test_worker_timeout_is_recorded_without_concurrency_rejection(self) -> None:
        with (
            mock.patch(
                "mapmover.routes.mcp.run_mcp_blocking",
                side_effect=MCPExecutionTimeoutError("resolve_point exceeded its budget"),
            ),
            mock.patch(
                "mapmover.routes.mcp.execution_status",
                return_value={"max_workers": 2, "active_workers": 1, "default_timeout_seconds": 120},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "request_id": "timeout-test", "lon": -123.1, "lat": 49.2},
            )

        self.assertEqual(payload["error"]["code"], "mcp_execution_timeout")
        self.assertEqual(payload["retry_after"], 5)
        self.assertEqual(payload["guidance"]["action"], "wait_then_retry")
        self.assertEqual(payload["clarification"]["reason"], "server_timeout")
        self.assertEqual(self.analytics_state["error_code"], "mcp_execution_timeout")
        self.assertFalse(self.analytics_state["concurrency_rejected"])
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["decision"], "deny")
        self.assertEqual(analytics["error_code"], "mcp_execution_timeout")
        self.assertEqual(analytics["query_granularity"], "single")
        self.assertEqual(analytics["metadata"]["execution_failure_kind"], "timeout")
        self.assertEqual(analytics["metadata"]["execution_timeout_seconds"], 120)

    def test_resolve_points_tool_challenges_point_batch_over_free_limit(self) -> None:
        """Over the free allowance the verifier decides, and its price is passed through."""
        challenge = (
            "challenge",
            {
                "status": "challenge",
                "message": "Commercial access is required for this capability.",
                "context": {"pricing": {"price_display": "$0.011306", "amount_usdc_base_units": 11306}},
                "challenge": {"opaque": True, "headers": {}},
            },
        )
        with (
            mock.patch(
                "mapmover.routes.mcp._tool_effective_access",
                return_value={"allow": True, "settlement_required": True, "access_lane": "metered"},
            ),
            mock.patch("mapmover.routes.mcp._commercial_access_decision", return_value=challenge),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "points": [{"lon": 0, "lat": 0} for _ in range(101)]},
            )

        self.assertTrue(payload["payment_required"])
        self.assertEqual(payload["limits"]["free_batch_limit"], 100)
        self.assertEqual(payload["error"]["code"], "payment_required")
        self.assertTrue(payload["quote_id"].startswith("pointquote_"))
        self.assertEqual(payload["quote"]["quote_id"], payload["quote_id"])
        # The caller must receive the verifier's real price, not a guess.
        self.assertEqual(payload["daedalmap_pricing"]["amount_usdc_base_units"], 11306)
        self.assertTrue(payload["challenge"]["opaque"])
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["decision"], "challenge")
        self.assertEqual(analytics["payment_rail"], "commercial_access")

    def test_dated_country_point_uses_temporal_exact_route(self) -> None:
        with (
            mock.patch("mapmover.runtime.temporal_admin_point_query._catalog_index", return_value=("index/manifest.json", "a" * 64)),
            mock.patch("mapmover.runtime.temporal_admin_point_query.resolve_points", return_value=[{
                "point": {"lon": -67.71172, "lat": 46.73989}, "country": "CAN",
                "matched": {"loc_id": "CAN-NB-1312-006", "admin_level": 3},
                "stack": [{"loc_id": "CAN", "admin_level": 0},
                          {"loc_id": "CAN-NB-1312-006", "admin_level": 3}],
                "as_of": "2021-06-01", "resolution_mode": "selected_source_edition_exact",
            }]) as temporal,
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations") as latest,
        ):
            payload = _tool_call(self.client, "resolve_point", {
                "scope_id": "CAN", "family": "administrative",
                "lat": 46.73989, "lon": -67.71172, "as_of": "2021-06-01",
            })
        self.assertEqual(payload["deepest_resolved_loc_id"], "CAN-NB-1312-006")
        self.assertEqual(payload["as_of"], "2021-06-01")
        self.assertEqual(payload["resolution_mode"], "selected_source_edition_exact")
        temporal.assert_called_once()
        latest.assert_not_called()

    def test_country_point_labels_and_mixed_boundary_years(self) -> None:
        from mapmover.routes.mcp import _shape_resolve_point_payload
        catalog = {"country_profiles": [{"country_code": "CAN", "label": "Canada",
                    "source_years_by_admin_level": {"0": [2025], "2": [2025], "3": [2025], "4": [2021]}}]}
        raw = {"country": {"loc_id": "CAN", "name": "CAN"},
               "selected_source_years": {"0": 2025, "2": 2025, "3": 2025, "4": 2021},
               "matched": {"loc_id": "CAN-ON-TORONTO", "name": "Toronto", "admin_level": 3},
               "stack": [{"loc_id": "CAN", "name": "CAN", "admin_level": 0},
                         {"loc_id": "CAN-ON-20", "name": "Toronto", "admin_level": 2},
                         {"loc_id": "CAN-ON-TORONTO", "name": "Toronto", "admin_level": 3},
                         {"loc_id": "CAN-ON-DA", "name": "0001", "admin_level": 4}]}
        with mock.patch("mapmover.runtime.geometry_catalog.load_geometry_catalog", return_value=catalog):
            result = _shape_resolve_point_payload(raw, "test")
        self.assertEqual(result["country"]["name"], "Canada")
        self.assertEqual(result["stack"][0]["name"], "Canada")
        self.assertEqual(result["stack"][1]["level_label"], "Census division")
        self.assertEqual(result["stack"][2]["level_label"], "Census subdivision")
        self.assertEqual(result["stack"][3]["source_year"], 2021)
        self.assertTrue(result["mixed_source_years"])

    def test_dated_point_fails_closed_without_index_or_supported_scope(self) -> None:
        with mock.patch("mapmover.runtime.temporal_admin_point_query._catalog_index", return_value=None):
            missing = _tool_call(self.client, "resolve_point", {
                "scope_id": "CAN", "family": "administrative",
                "lat": 46.7, "lon": -67.7, "as_of": "2021-06-01",
            })
        self.assertEqual(missing["error"]["code"], "temporal_point_index_unavailable")
        global_scope = _tool_call(self.client, "resolve_point", {
            "scope_id": "GLOBAL", "family": "administrative",
            "lat": 46.7, "lon": -67.7, "as_of": "2021-06-01",
        })
        self.assertEqual(global_scope["error"]["code"], "temporal_point_scope_unavailable")
        invalid = _mcp_call(self.client, "tools/call", {"name": "resolve_point", "arguments": {
            "scope_id": "CAN", "family": "administrative",
            "lat": 46.7, "lon": -67.7, "as_of": "2021-02-30",
        }})
        self.assertIn("as_of must be", invalid["error"]["message"])

    def test_shallow_point_rejects_legacy_deep_fields(self) -> None:
        payload = _tool_call(
            self.client,
            "resolve_point",
            {
                "lookup_mode": "deep",
                "target_admin_level": "admin_5",
                "points": [{"lon": 0, "lat": 0}],
            },
        )
        self.assertEqual(payload["error"]["code"], "shallow_point_contract_violation")

    def test_shallow_point_rejects_family_outside_selected_scope(self) -> None:
        payload = _tool_call(
            self.client, "resolve_point",
            {"lat": 29.7604, "lon": -95.3698, "scope_id": "GLOBAL", "family": "watershed"},
        )
        self.assertEqual(payload["error"]["code"], "invalid_point_family")

    def test_shallow_point_rejects_depth_selector_before_resolution(self) -> None:
        with mock.patch("mapmover.geometry_handlers.resolve_points_to_locations") as resolver:
            payload = _tool_call(
                self.client, "resolve_point",
                {"lat": 34.0, "lon": -118.2, "target_admin_level": "admin_2"},
            )
        self.assertEqual(payload["error"]["code"], "shallow_point_contract_violation")
        resolver.assert_not_called()

    def test_point_tools_reject_nested_selectors_and_invalid_coordinates(self) -> None:
        for tool, extra in (("resolve_point", {}), ("resolve_deep_point", {"shallow_loc_id": "USA-CA"})):
            with self.subTest(tool=tool):
                with mock.patch("mapmover.geometry_handlers.resolve_points_to_locations") as resolver:
                    nested = _tool_call(
                        self.client, tool,
                        {**extra, "points": [{"lat": 34.0, "lon": -118.2, "country_scope": "USA"}]},
                    )
                    invalid = _tool_call(
                        self.client, tool,
                        {**extra, "points": [{"lat": 91.0, "lon": -118.2}]},
                    )
                self.assertEqual(nested["error"]["code"], "point_contract_violation")
                self.assertEqual(invalid["error"]["code"], "invalid_point_coordinate")
                resolver.assert_not_called()

    def test_deep_point_requires_one_shallow_loc_id(self) -> None:
        payload = _tool_call(
            self.client,
            "resolve_deep_point",
            {
                "target_admin_level": "admin_5",
                "points": [{"lon": -118.2, "lat": 34.0}],
            },
        )
        self.assertEqual(payload["error"]["code"], "invalid_shallow_loc_id")

    def test_deep_point_skips_admin_geometry_when_country_has_no_deep_partitions(self) -> None:
        with (
            mock.patch("mapmover.runtime.family_point_resolution.shallow_scope", return_value=("GBR", "GBR-E92000001", None)),
            mock.patch("mapmover.runtime.admin_spine_query._has_deep_partitions", return_value=False),
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations") as resolver,
        ):
            payload = _tool_call(self.client, "resolve_deep_point", {
                "lat": 51.5, "lon": -0.12, "shallow_loc_id": "GBR-E92000001",
                "target_admin_level": "admin_4",
            })
        self.assertEqual(payload["error"]["code"], "deep_admin_unavailable")
        resolver.assert_not_called()

    def test_deep_point_rejects_extra_scope_and_missing_coordinate(self) -> None:
        with mock.patch("mapmover.runtime.family_point_resolution.shallow_scope") as scope:
            extra = _tool_call(
                self.client, "resolve_deep_point",
                {"lat": 34.0, "lon": -118.2, "shallow_loc_id": "USA-CA", "country_scope": "USA"},
            )
            missing = _tool_call(self.client, "resolve_deep_point", {"shallow_loc_id": "USA-CA"})
        self.assertEqual(extra["error"]["code"], "deep_point_contract_violation")
        self.assertEqual(missing["error"]["code"], "point_selection_required")
        scope.assert_not_called()

    def test_point_tools_enforce_disjoint_admin_ranges(self) -> None:
        shallow = _tool_call(
            self.client,
            "resolve_point",
            {"lat": 34.0, "lon": -118.2, "target_admin_level": "admin_4"},
        )
        deep = _tool_call(
            self.client,
            "resolve_deep_point",
            {
                "lat": 34.0,
                "lon": -118.2,
                "shallow_loc_id": "USA-CA",
                "target_admin_level": "admin_3",
            },
        )

        self.assertEqual(shallow["error"]["code"], "shallow_point_contract_violation")
        self.assertEqual(deep["error"]["code"], "deep_admin_level_required")

    def test_standard_bulk_passes_admin3_io_ceiling_with_selected_country_scope(self) -> None:
        identity = CallerIdentity(KIND_ACCOUNT, "user-1", CONFIDENCE_VERIFIED, auth_user_id="user-1")

        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [
                {
                    "matched": {"loc_id": "USA-CA-037", "admin_level": 2},
                    "stack": [{"loc_id": "USA"}, {"loc_id": "USA-CA-037"}],
                }
                for _ in points
            ]

        with (
            mock.patch("mapmover.routes.mcp.request_caller_identity", return_value=identity),
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve) as resolver,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "points": [{"lon": -118.2, "lat": 34.0} for _ in range(101)]},
            )

        self.assertEqual(payload["target_admin_level"], "up_to_admin_3")
        self.assertIsNone(resolver.call_args.kwargs["target_admin_level"])
        self.assertEqual(resolver.call_args.kwargs["max_admin_level"], 3)
        self.assertEqual(resolver.call_args.kwargs["country_scope"], "USA")
        self.assertFalse(resolver.call_args.kwargs["include_marine_context"])
        self.assertTrue(resolver.call_args.kwargs["shallow_banks_only"])

    def test_shallow_point_rejects_marine_context_selector(self) -> None:
        with (
            mock.patch(
                "mapmover.geometry_handlers.resolve_points_to_locations",
                return_value=[{"matched": {"loc_id": "CAN-BC", "admin_level": 1}, "stack": []}],
            ) as resolver,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"lat": 49.2827, "lon": -123.1207, "include_marine_context": True},
            )

        self.assertEqual(payload["error"]["code"], "shallow_point_contract_violation")
        resolver.assert_not_called()

    def test_deep_points_derive_admin_1_partition_from_shallow_loc_id(self) -> None:
        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [{"matched": {"loc_id": "USA-CA-037-1-001", "admin_level": 5}, "stack": []} for _ in points]

        with (
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve) as resolver,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_deep_point",
                {
                    "shallow_loc_id": "USA-CA-037",
                    "target_admin_level": "admin_5",
                    "points": [{"lon": -118.2, "lat": 34.0}],
                },
            )

        self.assertEqual(payload["shallow_loc_id"], "USA-CA-037")
        self.assertEqual(payload["family"], "administrative")
        self.assertEqual(resolver.call_args.kwargs["target_admin_level"], 5)
        self.assertIsNone(resolver.call_args.kwargs["max_admin_level"])
        self.assertEqual(resolver.call_args.kwargs["country_scope"], "USA")
        self.assertEqual(resolver.call_args.kwargs["admin_1_scope"], "USA-CA")
        self.assertFalse(resolver.call_args.kwargs["include_marine_context"])
        self.assertFalse(resolver.call_args.kwargs["shallow_banks_only"])

    def test_deep_family_lookup_skips_administrative_resolver(self) -> None:
        family_payload = [{
            "postal_area": {
                "family": "postal_area",
                "status": "matched",
                "matches": [{"loc_id": "USA-CA-037-POSTAL-90001"}],
            }
        }]
        with (
            mock.patch("mapmover.runtime.family_point_resolution.resolve_family_points", return_value=family_payload) as family_resolver,
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations") as admin_resolver,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_deep_point",
                {
                    "lat": 34.0,
                    "lon": -118.2,
                    "shallow_loc_id": "USA-CA-037",
                    "family": "postal_area",
                },
            )

        self.assertEqual(payload["family"], "postal_area")
        self.assertEqual(payload["family_result"]["status"], "matched")
        family_resolver.assert_called_once()
        admin_resolver.assert_not_called()

    def test_singular_point_tools_route_to_shallow_and_deep_banks(self) -> None:
        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [{"point": points[0], "matched": {"loc_id": "USA-CA-037", "admin_level": 2}, "stack": [{"loc_id": "USA"}, {"loc_id": "USA-CA"}]}]

        for tool, arguments, shallow in (
            ("resolve_point", {"lat": 34.0, "lon": -118.2, "scope_id": "USA", "family": "administrative"}, True),
            ("resolve_deep_point", {"lat": 34.0, "lon": -118.2, "shallow_loc_id": "USA-CA"}, False),
        ):
            with self.subTest(tool=tool):
                with (
                    mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve) as resolver,
                    mock.patch("mapmover.routes.mcp.log_api_query_event"),
                ):
                    payload = _tool_call(self.client, tool, arguments)
                self.assertEqual(payload["matched"]["loc_id"], "USA-CA-037")
                self.assertEqual(resolver.call_args.args[0], [{"lon": -118.2, "lat": 34.0}])
                self.assertEqual(resolver.call_args.kwargs["shallow_banks_only"], shallow)
                self.assertEqual(resolver.call_args.kwargs["admin_1_scope"], None if shallow else "USA-CA")

    def test_verified_account_uses_included_bulk_without_commercial_verifier(self) -> None:
        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [
                {
                    "point": {"lon": point["lon"], "lat": point["lat"]},
                    "matched": {"loc_id": "USA-CA-037", "admin_level": 2, "iso3": "USA"},
                    "stack": [{"loc_id": "USA"}, {"loc_id": "USA-CA-037"}],
                    "target_admin_level": "admin_2",
                }
                for point in points
            ]

        # A real identity, not a Mock: the included allowance now depends on the
        # caller's access tier, so a Mock would silently invent a lane.
        identity = CallerIdentity(KIND_ACCOUNT, "user-1", CONFIDENCE_VERIFIED, auth_user_id="user-1")
        with (
            mock.patch("mapmover.routes.mcp.request_caller_identity", return_value=identity),
            mock.patch("mapmover.routes.mcp._tool_paid_bulk_enforced", return_value=False),
            mock.patch("mapmover.routes.mcp._commercial_access_decision") as verifier_mock,
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "points": [{"lon": -118.2, "lat": 34.0} for _ in range(101)]},
            )
        self.assertEqual(payload["point_count"], 101)
        self.assertEqual(payload["resolved_count"], 101)
        verifier_mock.assert_not_called()

    def test_shallow_point_rejects_removed_bulk_preset(self) -> None:
        payload = _tool_call(
            self.client,
            "resolve_point",
            {"points": [{"lon": -79.4, "lat": 43.7}], "bulk_preset": "global_admin_1"},
        )
        self.assertEqual(payload["error"]["code"], "shallow_point_contract_violation")

    def test_shallow_point_rejects_country_scope(self) -> None:
        payload = _tool_call(
            self.client,
            "resolve_point",
            {"points": [{"lon": 0, "lat": 0}], "country_scope": "USA"},
        )
        self.assertEqual(payload["error"]["code"], "shallow_point_contract_violation")

    def test_resolve_points_refuses_when_the_verifier_is_unreachable(self) -> None:
        """Fail closed: a paid request must never execute for free."""
        with (
            mock.patch(
                "mapmover.routes.mcp._tool_effective_access",
                return_value={"allow": True, "settlement_required": True, "access_lane": "metered"},
            ),
            mock.patch(
                "mapmover.routes.mcp._commercial_access_decision",
                return_value=("unavailable", {"error": {"code": "commercial_access_unavailable"}}),
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "points": [{"lon": 0, "lat": 0} for _ in range(101)]},
            )

        self.assertEqual(payload["error"]["code"], "commercial_access_unavailable")
        self.assertEqual(analytics_mock.call_args.kwargs["decision"], "deny")

    def test_resolve_points_executes_and_records_settlement_when_allowed(self) -> None:
        """A settled call runs, and lands in analytics as paid rather than free."""

        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [
                {
                    "point": {"lon": point["lon"], "lat": point["lat"]},
                    "matched": {"loc_id": "TEST-1", "admin_level": 2, "iso3": "USA"},
                    "stack": [{"loc_id": "USA"}, {"loc_id": "TEST-1"}],
                    "target_admin_level": "admin_2",
                    "deeper_available": False,
                    "available_deeper_admin_levels": [],
                }
                for point in points
            ]

        allow = ("allow", {"status": "allow", "settlement": {"settlement_id": "settle-abc"}})
        with (
            mock.patch(
                "mapmover.routes.mcp._tool_effective_access",
                return_value={"allow": True, "settlement_required": True, "access_lane": "metered"},
            ),
            mock.patch("mapmover.credit_action_authorization.verified_credit_action_user_id", return_value="user-1"),
            mock.patch("mapmover.routes.mcp._commercial_access_decision", return_value=allow) as access_mock,
            mock.patch(
                "mapmover.routes.mcp.settle_commercial_access",
                return_value=(True, {"status": "allow", "context": {"account_credit": {"charged_micro_usd": 0}}}),
            ) as settle_mock,
            mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "points": [{"lon": 0, "lat": 0} for _ in range(101)]},
            )

        self.assertEqual(payload["point_count"], 101)
        access_kwargs = access_mock.call_args.kwargs
        self.assertTrue(access_kwargs["credit_authorized"])
        self.assertEqual(access_kwargs["credit_user_id"], "user-1")
        self.assertTrue(access_kwargs["pricing_quote"]["quote_id"].startswith("pointquote_"))
        settle_kwargs = settle_mock.call_args.kwargs
        self.assertEqual(settle_kwargs["actual_pricing"]["amount_usdc_base_units"], 0)
        self.assertEqual(settle_kwargs["meter_receipt"]["successful_distinct_items"], 1)
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["decision"], "allow")
        self.assertEqual(analytics["payment_rail"], "paid")
        self.assertEqual(analytics["metadata"]["settlement_id"], "settle-abc")

    def test_resolve_points_tool_trusted_token_executes_over_free_limit(self) -> None:
        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [
                {
                    "point": {"lon": point["lon"], "lat": point["lat"]},
                    "matched": {"loc_id": f"TEST-{point['row_index']}", "admin_level": 2, "iso3": "USA"},
                    "stack": [{"loc_id": "USA"}, {"loc_id": f"TEST-{point['row_index']}"}],
                    "target_admin_level": "admin_2",
                    "deeper_available": False,
                    "available_deeper_admin_levels": [],
                }
                for point in points
            ]

        with mock.patch.dict("os.environ", {"ARTIFACT_ACCESS_TOKENS": "tok_test_bypass"}):
            with (
                mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve) as bulk_mock,
                mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
            ):
                payload = _tool_call(
                    self.client,
                    "resolve_point",
                    {"scope_id": "USA", "family": "administrative", "points": [{"lon": 0, "lat": 0, "row_index": index} for index in range(101)]},
                    headers={"Authorization": "Bearer tok_test_bypass"},
                )

        self.assertEqual(payload["point_count"], 101)
        self.assertEqual(payload["resolved_count"], 101)
        bulk_mock.assert_called_once()
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["decision"], "allow")
        self.assertEqual(analytics["payment_rail"], "trusted_artifact")
        self.assertIsNotNone(analytics["artifact_token_id"])

    def test_resolve_points_tool_uses_per_tool_batch_limit_override(self) -> None:
        challenge = ("challenge", {"status": "challenge", "context": {}, "challenge": {}})
        with mock.patch.dict("os.environ", {"MCP_TOOL_BATCH_LIMIT_RESOLVE_POINT": "2"}):
            with (
                mock.patch(
                    "mapmover.routes.mcp._tool_effective_access",
                    return_value={"allow": True, "settlement_required": True, "access_lane": "metered"},
                ),
                mock.patch("mapmover.routes.mcp._commercial_access_decision", return_value=challenge),
                mock.patch("mapmover.routes.mcp.log_api_query_event"),
            ):
                payload = _tool_call(
                    self.client,
                    "resolve_point",
                    {"scope_id": "USA", "family": "administrative", "points": [{"lon": 0, "lat": 0} for _ in range(3)]},
                )

        self.assertEqual(payload["limits"]["free_batch_limit"], 2)
        self.assertEqual(payload["error"]["code"], "payment_required")

    def test_launch_free_waives_payment_but_keeps_item_limit(self) -> None:
        def fake_resolve(points, include_geometry=False, **_kwargs):
            return [
                {
                    "point": {"lon": point["lon"], "lat": point["lat"]},
                    "matched": {"loc_id": "USA-CA-037", "admin_level": 2, "iso3": "USA"},
                    "stack": [{"loc_id": "USA"}, {"loc_id": "USA-CA-037"}],
                    "target_admin_level": "admin_2",
                }
                for point in points
            ]

        policy = '{"schema_version":"1.0.0","policy_revision":"launch-test","mode":"launch_free"}'
        with mock.patch.dict(
            "os.environ",
            {
                "COMMERCIAL_ACCESS_ENABLED": "1",
                "MCP_TOOL_BATCH_LIMIT_RESOLVE_POINT": "2",
                "MCP_TOOL_PAID_BATCH_LIMIT_RESOLVE_POINT": "4",
                "DAEDALMAP_ACCESS_POLICY_JSON": policy,
            },
            clear=False,
        ):
            from access_policy_shared import clear_access_policy_cache

            clear_access_policy_cache()
            with (
                mock.patch(
                    "mapmover.runtime.geometry_catalog.geometry_bank_access_facts",
                    return_value=({"paid"}, True),
                ),
                mock.patch("mapmover.routes.mcp._commercial_access_decision") as verifier_mock,
                mock.patch("mapmover.geometry_handlers.resolve_points_to_locations", side_effect=fake_resolve),
                mock.patch("mapmover.routes.mcp.log_api_query_event"),
            ):
                payload = _tool_call(
                    self.client,
                    "resolve_point",
                    {"scope_id": "USA", "family": "administrative",
                        "points": [{"lon": 0, "lat": 0} for _ in range(3)],
                    },
                )
            clear_access_policy_cache()

        self.assertEqual(payload["point_count"], 3)
        self.assertEqual(payload["limit"], 4)
        self.assertIn("resolved_count", payload, payload)
        self.assertEqual(payload["resolved_count"], 3)
        verifier_mock.assert_not_called()

    def test_resolve_points_above_interactive_ceiling_returns_honest_v0_limit(self) -> None:
        with (
            mock.patch.dict("os.environ", {"MCP_TOOL_BATCH_LIMIT_RESOLVE_POINT": "2", "MCP_TOOL_PAID_BATCH_LIMIT_RESOLVE_POINT": "3"}),
            mock.patch("mapmover.routes.mcp._tool_paid_bulk_enforced", return_value=True),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_point",
                {"scope_id": "USA", "family": "administrative", "points": [{"lon": 0, "lat": 0} for _ in range(4)]},
            )
        self.assertFalse(payload["payment_required"])
        self.assertEqual(payload["error"]["code"], "interactive_limit_exceeded")
        self.assertEqual(payload["delivery"]["required_mode"], "not_available_in_v0")

    def test_coordinate_estimate_quotes_valid_points_without_resolving(self) -> None:
        from mapmover.routes.mcp import _point_lookup_quote_payload

        with (
            mock.patch("mapmover.routes.mcp._execute_point_lookup_tool") as resolver_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "estimate_conversion_job",
                {
                    "geography_binding": {"mode": "coordinates"},
                    "request_id": "try-points-abc",
                    "batch_id": "try-points-abc",
                    "point_count": 358,
                    "row_count": 444,
                },
            )
        resolver_mock.assert_not_called()
        self.assertTrue(payload["ok"], payload)
        self.assertEqual(payload["point_count"], 358)
        self.assertEqual(payload["skipped_rows"], 86)
        self.assertEqual(payload["quote"]["quantity"], 358)
        # The run's quote comes from the same helper with the same inputs, so
        # resolve_point authorizes against this estimate unchanged.
        expected = _point_lookup_quote_payload(
            tool_name="resolve_point",
            request_id="try-points-abc",
            batch_id="try-points-abc",
            point_count=358,
            free_limit=100,
            paid_limit=10_000,
        )
        self.assertEqual(payload["quote_id"], expected["quote_id"])

    def test_coordinate_estimate_rejects_counts_above_the_row_total(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "estimate_conversion_job",
                {
                    "geography_binding": {"mode": "coordinates"},
                    "request_id": "try-points-abc",
                    "point_count": 500,
                    "row_count": 444,
                },
            )
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "invalid_request")

    def test_geometry_availability_uses_metadata_only_fetch(self) -> None:
        metadata_rows = [
                {
                    "loc_id": "USA-CA-037",
                    "name": "Los Angeles County",
                    "admin_level": 2,
                    "centroid_lon": -118.25,
                    "centroid_lat": 34.05,
                    "bbox_min_lon": -119.0,
                    "bbox_min_lat": 33.0,
                    "bbox_max_lon": -117.0,
                    "bbox_max_lat": 35.0,
                }
        ]
        with (
            mock.patch("mapmover.runtime.reference_exchange.get_selection_geometry_metadata", return_value=metadata_rows) as metadata_mock,
            mock.patch("mapmover.runtime.reference_exchange.get_selection_geometries") as geometry_mock,
        ):
            payload = get_geometry_availability(["USA-CA-037", "USA-NOPE"])

        metadata_mock.assert_called_once_with(["USA-CA-037", "USA-NOPE"])
        geometry_mock.assert_not_called()
        self.assertEqual(payload["requested"], 2)
        self.assertEqual(payload["available"], 1)
        self.assertEqual(payload["missing"], 1)
        self.assertEqual(payload["items"][0]["has_shape"], True)
        self.assertEqual(payload["items"][1]["has_shape"], False)

    def test_get_geometry_metadata_uses_metadata_only_fetch(self) -> None:
        metadata_rows = [
            {
                "loc_id": "USA-CA-037",
                "name": "Los Angeles County",
                "admin_level": 2,
                "centroid_lon": -118.25,
                "centroid_lat": 34.05,
                "bbox_min_lon": -119.0,
                "bbox_min_lat": 33.0,
                "bbox_max_lon": -117.0,
                "bbox_max_lat": 35.0,
            }
        ]
        with (
            mock.patch("mapmover.runtime.reference_exchange.get_selection_geometry_metadata", return_value=metadata_rows) as metadata_mock,
            mock.patch("mapmover.runtime.reference_exchange.get_selection_geometries") as geometry_mock,
            mock.patch("mapmover.runtime.reference_exchange.get_location_info", return_value={"loc_id": "USA-CA-037"}),
        ):
            payload = get_geometry_references(["USA-CA-037", "USA-NOPE"], include_polygon=False)

        metadata_mock.assert_called_once_with(["USA-CA-037", "USA-NOPE"])
        geometry_mock.assert_not_called()
        self.assertEqual(payload["available"], 1)
        self.assertEqual(payload["results"][0]["name"], "Los Angeles County")
        self.assertNotIn("geometry", payload["results"][0])

    def test_get_geometry_single_normalizes_legacy_string_error(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.reference_exchange.get_geometry_references",
                return_value={
                    "ok": True,
                    "requested": 1,
                    "available": 0,
                    "missing": 1,
                    "results": [{"ok": False, "loc_id": "USA-NOPE", "has_shape": False, "error": "no geometry found"}],
                },
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(self.client, "get_shape", {"loc_id": "USA-NOPE"})

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "not_found")
        self.assertEqual(payload["items"][0]["error"]["message"], "no geometry found")
        self.assertEqual(analytics_mock.call_args.kwargs["error_code"], "not_found")

    def test_get_geometry_tool_accepts_loc_id_batch(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.reference_exchange.get_geometry_references",
                return_value={
                    "ok": True,
                    "requested": 2,
                    "items": [
                        {"ok": True, "loc_id": "USA-CA-037", "bbox": [-119, 33, -117, 35]},
                        {"ok": False, "loc_id": "USA-NOPE", "error": {"code": "not_found"}},
                    ],
                },
            ) as geometry_mock,
            mock.patch(
                "mapmover.routes.mcp._geometry_material_effective_access",
                return_value={"allow": True, "settlement_required": False, "access_lane": "free"},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "get_shape",
                {"batch_id": "geo-1", "loc_ids": ["USA-CA-037", "USA-NOPE"]},
            )

        geometry_mock.assert_called_once_with(["USA-CA-037", "USA-NOPE"], include_polygon=False, include_info=False)
        self.assertEqual(payload["batch_id"], "geo-1")
        self.assertEqual(payload["requested"], 2)
        self.assertEqual(payload["items"][0]["loc_id"], "USA-CA-037")
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["source_id"], "get_shape")
        self.assertEqual(analytics["capability_id"], "geometry_lookup")
        self.assertEqual(analytics["row_count"], 2)
        self.assertEqual(analytics["query_granularity"], "bulk_2")
        self.assertEqual(analytics["metadata"]["tool_mode"], "bulk")
        self.assertEqual(analytics["metadata"]["quantity"], 2)
        self.assertEqual(analytics["metadata"]["compute"]["input_count"], 2)
        self.assertEqual(analytics["metadata"]["compute"]["output_count"], 1)
        self.assertEqual(analytics["metadata"]["compute"]["include_polygon"], False)
        self.assertIn("geometry_fetch_ms", analytics["metadata"]["compute"]["stage_ms"])

    def test_point_and_geometry_schemas_keep_details_in_loc_id_info(self) -> None:
        envelope = _mcp_call(self.client, "tools/list")
        tools = {tool["name"]: tool for tool in envelope["result"]["tools"]}

        self.assertNotIn("include_geometry", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertIn("points", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertIn("lat", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertIn("lon", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertNotIn("include_marine_context", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertNotIn("target_admin_level", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertNotIn("lookup_mode", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertNotIn("country_scope", tools["resolve_point"]["inputSchema"]["properties"])
        self.assertIn("shallow_loc_id", tools["resolve_deep_point"]["inputSchema"]["properties"])
        self.assertIn("points", tools["resolve_deep_point"]["inputSchema"]["properties"])
        self.assertIn("lat", tools["resolve_deep_point"]["inputSchema"]["properties"])
        self.assertIn("family", tools["resolve_deep_point"]["inputSchema"]["properties"])
        self.assertNotIn("include_marine_context", tools["resolve_deep_point"]["inputSchema"]["properties"])
        self.assertNotIn("resolve_points", tools)
        self.assertNotIn("resolve_deep_points", tools)
        self.assertNotIn("lookup_mode", tools["resolve_deep_point"]["inputSchema"]["properties"])
        coordinate_fields = {"lat", "lon", "lng", "latitude", "longitude", "point", "points", "coordinates"}
        for name, tool in tools.items():
            if name in {"resolve_point", "resolve_deep_point"}:
                continue
            schema = tool["inputSchema"]
            self.assertTrue(schema.get("additionalProperties") is False, name)
            self.assertFalse(coordinate_fields & schema.get("properties", {}).keys(), name)
        self.assertNotIn("include_info", tools["get_shape"]["inputSchema"]["properties"])
        self.assertNotIn("detail", tools["get_shape"]["inputSchema"]["properties"])
        self.assertNotIn("scope", tools["get_shape"]["inputSchema"]["properties"])
        self.assertIn("Omitted scope_id and family select GLOBAL", tools["resolve_point"]["description"])
        self.assertEqual(tools["resolve_point"]["inputSchema"]["properties"]["scope_id"]["default"], "GLOBAL")
        self.assertEqual(tools["resolve_point"]["inputSchema"]["properties"]["family"]["default"], "administrative")

    def test_point_help_matches_discovery_and_rejects_unsupported_selectors(self) -> None:
        tools = {
            tool["name"]: tool
            for tool in _mcp_call(self.client, "tools/list")["result"]["tools"]
        }
        for name in ("resolve_point", "resolve_deep_point"):
            with self.subTest(name=name):
                help_payload = _tool_call(self.client, "get_tool_help", {"tool_name": name})
                self.assertEqual(help_payload["input_schema"], tools[name]["inputSchema"])
                self.assertFalse(help_payload["input_schema"]["additionalProperties"])
                self.assertTrue(help_payload["examples"])
        shallow_help = _tool_call(self.client, "get_tool_help", {"tool_name": "resolve_point"})
        for example in shallow_help["examples"]:
            self.assertIn("scope_id", example)
            self.assertIn("family", example)
        self.assertNotIn("target_admin_level", shallow_help["input_schema"]["properties"])
        self.assertNotIn("include_marine_context", shallow_help["input_schema"]["properties"])
        self.assertIn("directly recorded loc_id connections", tools["get_loc_id_info"]["description"])
        self.assertNotIn("as_of", tools["get_loc_id_info"]["inputSchema"]["properties"])
        self.assertIn("exact existing loc_ids", tools["get_shape"]["description"])
        self.assertIn("never substituted", tools["get_shape"]["description"])
        self.assertNotIn("check_geometry", tools)
        self.assertIn("include_polygon=true", tools["get_shape"]["description"])

    def test_non_resolver_rejects_coordinate_input_with_point_next_step(self) -> None:
        for tool_name, arguments in (
            ("get_shape", {"loc_id": "USA-CA", "lat": 34.0, "lon": -118.0}),
            ("get_loc_id_info", {"point": {"lat": 34.0, "lon": -118.0}}),
            ("get_data", {"pack_id": "test", "points": [{"lat": 34.0, "lon": -118.0}]}),
            ("compare_geographies", {"coordinates": [-118.0, 34.0]}),
        ):
            with self.subTest(tool=tool_name):
                envelope = _mcp_call(
                    self.client, "tools/call", {"name": tool_name, "arguments": arguments},
                    path="/mcp",
                )
                self.assertEqual(envelope["error"]["code"], -32602)
                self.assertEqual(envelope["error"]["data"]["error"]["code"], "point_resolution_required")
                self.assertEqual(envelope["error"]["data"]["next_step"]["tool"], "resolve_point")

    def test_get_shape_rejects_admin_scope_before_shape_read(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.geometry_tool_jobs.resolve_geometry_selection",
            ) as selection_mock,
            mock.patch(
                "mapmover.runtime.reference_exchange.get_geometry_references",
            ) as geometry_mock,
        ):
            envelope = _mcp_call(self.client, "tools/call", {"name": "get_shape", "arguments":
                                 {"scope": {"parent_loc_id": "USA-TX", "admin_level": "admin_2"}}})
        self.assertEqual(envelope["error"]["code"], -32602)
        selection_mock.assert_not_called()
        geometry_mock.assert_not_called()

    def test_paid_geometry_is_challenged_before_polygon_read(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.geometry_tool_jobs.resolve_geometry_selection",
                return_value=(["USA-TX-201"], None),
            ),
            mock.patch(
                "mapmover.geometry_handlers.get_selection_geometry_metadata",
                return_value=[{"loc_id": "USA-TX-201", "bank_id": "usa_admin"}],
            ),
            mock.patch(
                "mapmover.routes.mcp._geometry_material_effective_access",
                return_value={"allow": True, "settlement_required": True, "access_lane": "metered"},
            ),
            mock.patch("mapmover.routes.mcp.commercial_access_enabled", return_value=True),
            mock.patch(
                "mapmover.routes.mcp._commercial_access_decision",
                return_value=("challenge", {"status": "challenge", "message": "Payment required"}),
            ),
            mock.patch("mapmover.runtime.reference_exchange.get_geometry_references") as geometry_mock,
        ):
            payload = _tool_call(
                self.client,
                "get_shape",
                {"loc_id": "USA-TX-201", "include_polygon": True},
            )

        self.assertTrue(payload["payment_required"])
        self.assertEqual(payload["error"]["code"], "payment_required")
        geometry_mock.assert_not_called()

    def test_get_geometry_polygons_use_a_tighter_default_limit(self) -> None:
        loc_ids = [f"USA-TEST-{index:03d}" for index in range(101)]
        with (
            mock.patch("mapmover.runtime.reference_exchange.get_geometry_references") as geometry_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "get_shape",
                {"loc_ids": loc_ids, "include_polygon": True},
            )

        self.assertEqual(payload["limit"], 100)
        self.assertEqual(payload["error"]["code"], "too_many_loc_ids")
        self.assertEqual(payload["guidance"]["action"], "narrow_or_split")
        geometry_mock.assert_not_called()

    def test_get_geometry_polygon_limit_is_authored_in_the_access_registry(self) -> None:
        from tool_access_shared import tool_sub_limit

        policy = tool_sub_limit("get_shape", "polygons")

        self.assertEqual(policy["free_item_limit"], 100)
        self.assertEqual(policy["limit_env"], "MCP_TOOL_POLYGON_BATCH_LIMIT_GET_GEOMETRY")

    def test_get_geometry_tool_trusted_token_bypasses_batch_limit(self) -> None:
        with mock.patch.dict("os.environ", {"ARTIFACT_ACCESS_TOKENS": "tok_test_bypass", "MCP_TOOL_BATCH_LIMIT_GET_GEOMETRY": "2"}):
            with (
                mock.patch(
                    "mapmover.runtime.reference_exchange.get_geometry_references",
                    return_value={
                        "ok": True,
                        "requested": 3,
                        "available": 3,
                        "missing": 0,
                        "results": [
                            {"ok": True, "loc_id": "USA-CA-037", "has_shape": True},
                            {"ok": True, "loc_id": "USA-NY-061", "has_shape": True},
                            {"ok": True, "loc_id": "USA-IL-031", "has_shape": True},
                        ],
                    },
                ) as geometry_mock,
                mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
            ):
                payload = _tool_call(
                    self.client,
                    "get_shape",
                    {"loc_ids": ["USA-CA-037", "USA-NY-061", "USA-IL-031"]},
                    headers={"Authorization": "Bearer tok_test_bypass"},
                )

        geometry_mock.assert_called_once()
        self.assertEqual(payload["requested"], 3)
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["payment_rail"], "trusted_artifact")
        self.assertIsNotNone(analytics["artifact_token_id"])

    def test_tool_rate_limit_uses_per_tool_override(self) -> None:
        with mock.patch.dict(
            "os.environ",
            {
                "MCP_LIVE_TOOL_RATE_LIMIT": "10",
                "MCP_TOOL_RATE_LIMIT_RESOLVE_POINT": "4",
                "MCP_TOOL_RATE_WINDOW_SECONDS_RESOLVE_POINT": "30",
                "MCP_TOOL_RATE_LIMIT_RESOLVE_POINT_PLUS": "40",
            },
        ):
            self.assertEqual(_tool_rate_limit_for_tier("resolve_point", "free"), (4, 30))
            self.assertEqual(_tool_rate_limit_for_tier("resolve_point", "plus"), (40, 30))

    def test_get_geography_family_lists_scopes(self) -> None:
        payload = _tool_call(
            self.client,
            "get_geography",
            {"family_id": "postal_area"},
        )
        self.assertEqual({row["scope_id"] for row in payload["coverage"]}, {"CAN", "USA"})

    def test_geography_discovery_recognizes_selected_legacy_family_bank(self) -> None:
        catalog = {"schema_version": "1.1.0", "geometry_banks": [{
            "scope": "CAN", "family": "named_geographical_feature",
            "geometry_path": "geometry/named.parquet"}], "family_edition_index": []}
        family_index = {"named_feature": {"label": "Named features",
                                          "countries": [{"country_code": "CAN"}], "scopes": []}}
        with (
            mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog),
            mock.patch("mapmover.runtime.reference_exchange._published_geometry_family_index", return_value=family_index),
            mock.patch("mapmover.runtime.reference_exchange._public_catalog_records",
                       side_effect=lambda payload, key: payload.get(key, [])),
        ):
            row = geography_detail(family_id="named_feature")["coverage"][0]
        self.assertEqual(row["selected_geometry_bank_count"], 1)
        self.assertTrue(row["has_shapes"])
        self.assertIsNone(row["selected_shape_count"])
        self.assertEqual(row["selected_shape_count_status"], "not_declared")
        self.assertEqual(row["year_selection"]["status"], "no_dated_edition")
        self.assertEqual(row["known_vintage_years_basis"], "source_bank_vintage_hint_not_admitted_edition")

    def test_domain_reference_nodes_are_reported_in_family_wide_coverage(self) -> None:
        catalog = {"schema_version": "1.1.0", "geometry_banks": [], "family_edition_index": [],
                   "domain_profiles": [{"release_unit_id": "MARINE", "release_version": "1.1.0",
                     "family_coverage": [{"family_id": "named_feature", "source_editions": [
                         {"source_edition": None, "node_count": 161}]}]}]}
        family_index = {"named_feature": {"label": "Named features", "countries": [],
                                          "scopes": ["MARINE"]}}
        with (mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog),
              mock.patch("mapmover.runtime.reference_exchange._published_geometry_family_index", return_value=family_index),
              mock.patch("mapmover.runtime.reference_exchange._public_catalog_records",
                         side_effect=lambda payload, key: payload.get(key, []))):
            row = geography_detail(family_id="named_feature")["coverage"][0]
        self.assertEqual(row["scope_id"], "MARINE")
        self.assertEqual(row["reference_node_count"], 161)
        self.assertTrue(row["has_reference_nodes"])
        self.assertFalse(row["has_shapes"])
        self.assertEqual(row["year_selection"]["status"], "no_dated_edition")

    def test_domain_selected_shape_count_uses_pinned_footer(self) -> None:
        catalog = {"schema_version": "1.1.0", "geometry_banks": [], "family_edition_index": [],
                   "domain_profiles": [{"release_unit_id": "MARINE", "release_version": "1.1.0",
                     "family_coverage": [{"family_id": "water_body", "available": True}],
                     "active_release": {"runtime_artifacts": {"family_shape_banks": {
                         "water_body": {"sha256": "pinned", "row_count": 235},
                     }}}}]}
        family_index = {"water_body": {"label": "Water bodies", "countries": [],
                                        "scopes": ["MARINE"]}}
        with (mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog),
              mock.patch("mapmover.runtime.reference_exchange._published_geometry_family_index", return_value=family_index),
              mock.patch("mapmover.runtime.reference_exchange._public_catalog_records",
                         side_effect=lambda payload, key: payload.get(key, []))):
            row = geography_detail(family_id="water_body", scope_id="MARINE")["coverage"][0]
        self.assertTrue(row["has_shapes"])
        self.assertEqual(row["selected_geometry_bank_count"], 1)
        self.assertEqual(row["selected_shape_count"], 235)
        self.assertEqual(row["selected_shape_count_status"], "declared")
        self.assertEqual(row["selected_shape_count_basis"], "selected_release_parquet_footer")

    def test_country_family_full_detail_stays_metadata_sized(self) -> None:
        payload = _tool_call(
            self.client, "get_geography", {"scope_id": "CAN", "year": 2014},
        )
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["admin_spine"]["active_admin_depth"], 5)
        self.assertLess(len(json.dumps(payload).encode("utf-8")), 200_000)
        self.assertTrue(all(row["edition_index_status"] in
                            {"available", "source_editions_only", "source_edition_unrecorded",
                             "selected_detail_temporal_profile_by_admin_level"}
                            for row in payload["coverage"]))
        self.assertTrue(all(row["year_selection"]["selected_edition_year"] is None
                            or row["year_selection"]["selected_edition_year"] <= 2014
                            for row in payload["coverage"]))

    def test_geography_year_selection_uses_admitted_editions_only(self) -> None:
        catalog = dict(load_geometry_catalog())
        catalog["family_edition_index"] = [
            {"scope_id": "CAN", "family_id": "health_region", "edition_year": 2011,
             "authority": "A", "publication_status": "published"},
            {"scope_id": "CAN", "family_id": "health_region", "edition_year": 2011,
             "authority": "B", "publication_status": "published"},
            {"scope_id": "CAN", "family_id": "health_region", "edition_year": 2013,
             "authority": "candidate", "publication_status": "candidate"},
            {"scope_id": "CAN", "family_id": "health_region", "edition_year": 2016,
             "authority": "C", "publication_status": "published"},
        ]
        with mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog):
            rows = geography_detail(scope_id="CAN", year=2014)["coverage"]
            row = next(item for item in rows if item["family_id"] == "health_region")
            self.assertEqual(row["year_selection"]["selected_edition_year"], 2011)
            self.assertEqual(row["year_selection"]["status"], "previous_available")
            self.assertTrue(row["year_selection"]["double_check"])
            self.assertEqual({item["authority"] for item in row["year_selection"]["editions"]}, {"A", "B"})
            earlier = geography_detail(scope_id="CAN", year=2010)["coverage"]
            row = next(item for item in earlier if item["family_id"] == "health_region")
            self.assertEqual(row["year_selection"]["status"], "no_previous_edition")
            defaulted = geography_detail(scope_id="CAN")
            row = next(item for item in defaulted["coverage"] if item["family_id"] == "health_region")
            self.assertTrue(defaulted["year_defaulted"])
            self.assertEqual(row["year_selection"]["requested_year"], defaulted["requested_year"])
            self.assertEqual(row["year_selection"]["selected_edition_year"],
                             max(value for value in (2011, 2016) if value <= defaulted["requested_year"]))

    def test_temporal_country_code_uses_selected_profile_label(self) -> None:
        from mapmover.runtime.temporal_admin_point_query import _presented_name

        with mock.patch("mapmover.runtime.temporal_admin_point_query.load_geometry_catalog",
                        return_value={"country_profiles": [{"country_code": "CAN", "label": "Canada"}]}):
            self.assertEqual(_presented_name({"admin_level": 0, "name": "CAN"}, "CAN"),
                             {"name": "Canada", "source_name": "CAN"})
            self.assertEqual(_presented_name({"admin_level": 1, "name": "Nova Scotia"}, "CAN"),
                             {"name": "Nova Scotia"})

    def test_country_admin_discovery_uses_selected_level_years(self) -> None:
        catalog = {"schema_version": "1.1.0", "geometry_banks": [], "family_edition_index": [],
                   "country_profiles": [{"country_code": "CAN", "detail_temporal_release": {"path": "selected"},
                     "source_years_by_admin_level": {"0": [2020, 2021, 2025], "4": [2021]}}],
                   "country_family_coverage": [{"country_code": "CAN", "families": [
                       {"family_id": "administrative", "hierarchy_levels": []}]}]}
        family_index = {"administrative": {"label": "Administrative",
                                            "countries": [{"country_code": "CAN"}], "scopes": []}}
        with (
            mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog),
            mock.patch("mapmover.runtime.reference_exchange._published_geometry_family_index", return_value=family_index),
            mock.patch("mapmover.runtime.reference_exchange._public_catalog_records",
                       side_effect=lambda payload, key: payload.get(key, [])),
            mock.patch("mapmover.runtime.bridge_mcp.country_bridge_coverage", return_value=[]),
        ):
            row = geography_detail(family_id="administrative", scope_id="CAN", year=2025)["coverage"][0]
        self.assertEqual(row["edition_years"], [2020, 2021, 2025])
        self.assertEqual(row["known_vintage_years_basis"], "selected_detail_temporal_profile_by_admin_level")
        self.assertEqual(row["year_selection"]["selected_source_year_by_admin_level"], {"0": 2025, "4": 2021})
        self.assertTrue(row["year_selection"]["mixed_source_years"])
        self.assertTrue(row["year_selection"]["double_check"])
        self.assertIn("admin_spine.hierarchy_node_count", row["selected_shape_count_note"])

    def test_admin_hierarchy_count_labels_one_selected_view(self) -> None:
        from mapmover.runtime.reference_exchange import _scope_spine_metadata

        profile = {"country_code": "CAN", "spine_coverage": {
            "spine_family_id": "administrative", "admin_hierarchy_node_count": 562080,
            "admin_hierarchy_levels": [
                {"admin_level": 0, "node_count": 1, "source_year": 2025},
                {"admin_level": 5, "node_count": 498786, "source_year": 2021},
            ],
        }}
        result = _scope_spine_metadata(profile, {})
        self.assertEqual(result["hierarchy_node_count"], 562080)
        self.assertEqual(result["hierarchy_count_basis"], "current_selected_admin_view_by_level")
        self.assertIn("not a total across historical editions", result["hierarchy_count_note"])
        self.assertEqual(result["hierarchy_levels"][1]["source_year"], 2021)

    def test_composite_can_authority_and_declared_family_counts(self) -> None:
        catalog = {"schema_version": "1.1.0", "geometry_banks": [
            {"scope": "CAN", "family_id": "health_region", "family": "health_region",
             "geometry_path": "bank-one.parquet", "feature_count": 7, "vintage": "2026"},
            {"scope": "CAN", "family_id": "health_region", "family": "health_region",
             "geometry_path": "bank-two.parquet", "feature_count": 5, "vintage": "2026"},
        ], "family_edition_index": [{
            "scope_id": "CAN", "family_id": "health_region", "edition_year": 2026,
            "publication_status": "published", "authority": "Province of British Columbia",
            "bank_id": "can_can_provincial_health_region_test",
            "source_reference_urls": ["https://example.test/bc", "https://example.test/ns"],
        }], "country_profiles": [], "country_family_coverage": []}
        family_index = {"health_region": {"label": "Health regions",
                        "countries": [{"country_code": "CAN"}], "scopes": []}}
        with (
            mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog),
            mock.patch("mapmover.runtime.reference_exchange._published_geometry_family_index", return_value=family_index),
            mock.patch("mapmover.runtime.reference_exchange._public_catalog_records",
                       side_effect=lambda payload, key: payload.get(key, [])),
            mock.patch("mapmover.runtime.bridge_mcp.country_bridge_coverage", return_value=[]),
        ):
            row = geography_detail(family_id="health_region", scope_id="CAN", year=2026)["coverage"][0]
        self.assertEqual(row["selected_shape_count"], 12)
        self.assertEqual(row["selected_shape_count_status"], "declared")
        edition = row["year_selection"]["editions"][0]
        self.assertEqual(edition["authority"], "Multiple provincial sources")
        self.assertEqual(edition["source_authority"], "Province of British Columbia")
        self.assertEqual(catalog["family_edition_index"][0]["authority"], "Province of British Columbia")

    def test_get_pack_rejects_geometry_selector(self) -> None:
        envelope = _mcp_call(self.client, "tools/call", {"name": "get_pack", "arguments":
                             {"pack_id": "postal_area"}}, path="/mcp/boundaries")
        self.assertEqual(envelope["error"]["code"], -32602)

    def test_get_pack_returns_machine_metadata_without_text_copy(self) -> None:
        pack = {"pack_id": "example_pack", "sources": [{
            "source_id": "example_source", "metrics": {"example_metric": {"name": "Example"}},
        }]}
        # The suite shares one in-process rate limiter; keep these calls out of its budget.
        with mock.patch("mapmover.routes.mcp.load_api_pack_detail", return_value=pack), \
             mock.patch("mapmover.data_loading.load_source_metadata", return_value=None), \
             mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None):
            envelope = _mcp_call(self.client, "tools/call", {
                "name": "get_pack", "arguments": {"pack_id": "example_pack"},
            }, path="/mcp")
            narrowed = _mcp_call(self.client, "tools/call", {
                "name": "get_pack", "arguments": {"pack_id": "example_pack", "source_id": "example_source"},
            }, path="/mcp")

        result = envelope["result"]
        self.assertEqual(result["structuredContent"]["detail"], "sources")
        self.assertEqual(result["structuredContent"]["sources"][0]["metric_count"], 1)
        self.assertEqual(result["content"], [])
        source_view = narrowed["result"]["structuredContent"]
        self.assertEqual(source_view["detail"], "source_metrics")
        self.assertEqual([m["metric_id"] for m in source_view["metrics"]], ["example_metric"])

    def test_discovery_contracts_reject_extra_fields_before_lookup(self) -> None:
        for name, arguments in (
            ("get_catalog", {"catalog": "geometry", "country_scope": "CAN"}),
            ("get_pack", {"pack_id": "earthquakes", "catalog": "data"}),
            ("get_geography", {"scope_id": "CAN", "family_id": "administrative"}),
            ("get_geography", {"scope_id": "CAN", "year": "2014"}),
            ("get_shape", {"loc_id": "CAN", "scope": {"parent_loc_id": "CAN", "admin_level": 1}}),
        ):
            with self.subTest(name=name, arguments=arguments):
                envelope = _mcp_call(self.client, "tools/call", {"name": name, "arguments": arguments})
                self.assertEqual(envelope["error"]["code"], -32602)

    def test_geography_unknown_id_is_typed_and_metadata_only(self) -> None:
        with mock.patch("mapmover.runtime.reference_exchange.get_geometry_references") as shape_read:
            envelope = _mcp_call(self.client, "tools/call", {
                "name": "get_geography", "arguments": {"scope_id": "ZZZ"},
            })
        payload = envelope["result"]["structuredContent"]
        self.assertEqual(payload["error"]["code"], "scope_not_found")
        self.assertIn("ZZZ", envelope["result"]["content"][0]["text"])
        shape_read.assert_not_called()

    def test_geometry_catalog_lists_families_scopes_and_download_url(self) -> None:
        envelope = _mcp_call(self.client, "tools/call", {"name": "get_catalog", "arguments": {"catalog": "geometry"}})
        payload = envelope["result"]["structuredContent"]
        self.assertTrue(any(row["family_id"] == "postal_area" for row in payload["families"]))
        self.assertTrue(any(row["scope_id"] == "MARINE" for row in payload["scopes"]))
        self.assertEqual(payload["download_url"], "https://app.daedalmap.com/api/v1/geometry/catalog/download")
        self.assertNotIn("geometry_banks", payload)
        self.assertEqual(envelope["result"]["content"], [])

    def test_convert_reference_defaults_to_loc_id(self) -> None:
        payload = _tool_call(
            self.client,
            "convert_reference",
            {"iso3": "USA", "from_system": "loc_id", "value": "USA-CA"},
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["to_system"], "daedalmap.loc_id")
        self.assertEqual(payload["results"], [{"system": "daedalmap.loc_id", "value": "USA-CA"}])

    def test_get_geography_uses_global_domain_for_non_country_release_units(self) -> None:
        payload = _tool_call(
            self.client,
            "get_geography", {"scope_id": "MARINE"},
        )
        self.assertTrue(payload["ok"])
        self.assertTrue(any(row["family_id"] == "water_body" for row in payload["coverage"]))
        self.assertEqual(payload["admin_spine"]["release_unit_kind"], "global_domain")

    def test_shared_spine_discovery_projects_marine_and_country_metadata(self) -> None:
        catalog = copy.deepcopy(load_geometry_catalog())
        marine = next(row for row in catalog["domain_profiles"]
                      if row.get("release_unit_id") == "MARINE")
        marine["family_ids"] = ["water_body"]
        marine["release_version"] = "1.1.0"
        marine["admin_levels"] = [{"level": 0, "label": "Marine 0"}]
        marine["family_coverage"] = [{
            "family_id": "water_body", "available": True,
            "coverage_status": "published_selected_scope",
            "hierarchy_levels": [{"admin_level": 0, "node_count": 1}],
            "source_editions": [{"source_system": "SeaVoX", "source_edition": "v19",
                                "node_count": 1}],
        }]
        marine["spine_coverage"] = {
            "spine_family_id": "water_body", "root_loc_id": "MARINE",
            "active_admin_depth": 0, "max_admin_level": 0,
            "admin_hierarchy_node_count": 1,
            "admin_hierarchy_coverage_status": "complete_declared_scope",
            "admin_hierarchy_levels": [{"admin_level": 0, "node_count": 1}],
            "strict_parent_count": 1,
            "nodes": [{"loc_id": "MARINE-XOP", "name": "PACIFIC OCEAN",
                       "level": 0, "parent_loc_id": "MARINE"}],
        }
        with mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog",
                        return_value=catalog):
            marine_result = geography_detail(scope_id="MARINE")
            country_result = geography_detail(scope_id="CAN")
        self.assertEqual(marine_result["admin_spine"]["spine_family_id"], "water_body")
        self.assertEqual(marine_result["admin_spine"]["hierarchy_node_count"], 1)
        self.assertEqual(marine_result["admin_spine"]["nodes"][0]["parent_loc_id"], "MARINE")
        self.assertEqual(marine_result["admin_spine"]["nodes"][0]["name"], "Pacific Ocean")
        self.assertEqual(marine_result["admin_spine"]["nodes"][0]["source_name"], "PACIFIC OCEAN")
        self.assertEqual(marine_result["admin_spine"]["nodes_omitted_count"], 0)
        water = next(row for row in marine_result["coverage"]
                     if row["family_id"] == "water_body")
        self.assertEqual(water["available_levels"][0]["admin_level"], 0)
        self.assertEqual(water["source_editions"][0]["source_edition"], "v19")
        self.assertEqual(water["edition_index_status"], "source_editions_only")
        self.assertEqual(water["year_selection"]["status"], "no_dated_edition")
        self.assertEqual(country_result["admin_spine"]["spine_family_id"], "administrative")
        self.assertGreater(country_result["admin_spine"]["hierarchy_node_count"], 0)
        marine["family_coverage"][0]["source_editions"][0]["source_edition"] = None
        with mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog",
                        return_value=catalog):
            undated = geography_detail(scope_id="MARINE", family_id="water_body")
        self.assertEqual(undated["coverage"][0]["edition_index_status"],
                         "source_edition_unrecorded")

    def test_published_domain_catalog_projection_uses_active_release_banks(self) -> None:
        catalog = copy.deepcopy(load_geometry_catalog())
        with mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog",
                        return_value=catalog):
            global_result = geography_detail(scope_id="GLOBAL")
            marine_result = geography_detail(scope_id="MARINE")
        for result, version, spine_family in (
            (global_result, "1.2.0", "administrative"),
            (marine_result, "1.1.0", "water_body"),
        ):
            spine = result["admin_spine"]
            self.assertEqual(spine["release_version"], version)
            self.assertEqual(spine["spine_family_id"], spine_family)
            self.assertGreater(spine["hierarchy_node_count"], 0)
            self.assertTrue(spine["description"])
            self.assertTrue(all(row["has_shapes"] and row["selected_geometry_bank_count"] > 0
                                for row in result["coverage"]))
        self.assertGreater(marine_result["admin_spine"]["nodes_omitted_count"], 0)
        self.assertLess(len(marine_result["admin_spine"]["nodes"]), 20)

    def test_read_geometry_catalog_returns_agent_summary(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.load_geometry_catalog",
            return_value={
                "schema_version": "1.1.0",
                "generated_at": "2026-08-03T18:25:18Z",
                "geometry_families": [{"family": "admin_boundary", "label": "Admin", "feature_count": 10}],
                "geometry_products": [
                    {
                        "product_id": "global_admin_spine",
                        "label": "Global Admin Spine",
                        "scope": "Global",
                        "family": "admin_base",
                        "feature_count": 10,
                        "has_shapes": True,
                        "admin_coverage": {
                            "min_admin_level": 0,
                            "max_admin_level": 2,
                            "levels": [{"admin_level": "admin_2", "label": "county", "row_count": 10}],
                        },
                    }
                ],
                "crosswalk_artifacts": [{"source_family": "overlay_zcta", "status": "complete"}],
                "geometry_collections": [],
                "release_packages": [],
                "resolver_groups": [],
                "named_reference_objects": [],
            },
        ):
            payload = read_geometry_catalog(view="summary")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["view"], "summary")
        self.assertEqual(payload["schema_version"], "1.1.0")
        self.assertEqual(payload["counts"]["geometry_products"], 1)
        self.assertEqual(payload["admin_coverage"][0]["product_id"], "global_admin_spine")
        self.assertEqual(payload["app_summary_endpoint"], "https://app.daedalmap.com/api/v1/geometry/catalog")
        self.assertEqual(payload["catalog_path"], "geometry/geometry_catalog.json")
        self.assertIn("/api/v1/geometry/catalog/download", payload["download_url"])

    def test_read_geometry_catalog_returns_concise_capabilities(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.load_geometry_catalog",
            return_value={
                "schema_version": "1.1.0",
                "global_admin_baseline": [
                    {"country_code": "BRA", "max_admin_level": 2},
                    {"country_code": "AUS", "max_admin_level": 2},
                ],
                "country_family_coverage": [{
                    "country_code": "AUS",
                    "label": "Australia",
                    "active_admin_depth": 6,
                    "available_family_ids": ["administrative"],
                }],
            },
        ):
            payload = read_geometry_catalog(view="capabilities")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["view"], "capabilities")
        self.assertEqual(payload["capabilities"]["enhanced_country_codes"], ["AUS"])
        self.assertEqual(payload["capabilities"]["global_baseline"]["geographic_entity_count"], 2)
        self.assertNotIn("candidate_countries", payload["capabilities"])
        self.assertNotIn("country_programs", payload["capabilities"])

    def test_read_geometry_catalog_country_view_is_catalog_driven(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.load_geometry_catalog",
            return_value={
                "schema_version": "1.1.1",
                "country_profiles": [{
                    "country_code": "NZL",
                    "label": "New Zealand",
                    "release_status": "published",
                    "release_version": "1.0.0",
                    "admin_levels": [{"level": 0}, {"level": 3}],
                    "query_layout_manifest": "geometry/countries/NZL/releases/geometry/r/runtime/admin_spine/manifest.json",
                    "reference_graph_manifest": "geometry/countries/NZL/releases/geometry/r/runtime/reference_graph/manifest.json",
                }],
                "country_family_coverage": [{
                    "country_code": "NZL",
                    "active_admin_depth": 3,
                    "available_family_ids": ["administrative", "place_or_municipality"],
                    "complete_family_ids": ["administrative"],
                    "admin_hierarchy_coverage_status": "complete",
                    "admin_hierarchy_coverage_complete": True,
                    "admin_hierarchy_node_count": 1234,
                    "families": [{
                        "family_id": "place_or_municipality",
                        "label": "Places",
                        "available": True,
                        "publication_status": "published",
                        "coverage_status": "partial",
                        "coverage_complete": False,
                        "coverage_basis": "partial_children",
                        "unresolved_jurisdictions": ["STL"],
                    }],
                }],
            },
        ):
            payload = read_geometry_catalog(view="countries")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["counts"]["country_profiles"], 1)
        self.assertEqual(payload["countries"][0]["country_code"], "NZL")
        self.assertEqual(payload["countries"][0]["active_admin_depth"], 3)
        self.assertEqual(
            payload["countries"][0]["available_family_ids"],
            ["administrative", "place_or_municipality"],
        )
        self.assertTrue(payload["countries"][0]["query_layout_available"])
        self.assertTrue(payload["countries"][0]["reference_graph_available"])
        self.assertEqual(payload["countries"][0]["complete_family_ids"], ["administrative"])
        self.assertTrue(payload["countries"][0]["admin_hierarchy_coverage_complete"])
        self.assertEqual(payload["countries"][0]["families"][0]["coverage_status"], "partial")
        self.assertEqual(payload["countries"][0]["families"][0]["unresolved_jurisdictions"], ["STL"])

    def test_read_geometry_catalog_full_view_redirects_to_bulk_download(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.load_geometry_catalog",
            return_value={
                "schema_version": "1.1.0",
                "global_admin_baseline": [{"country_code": "FRA", "max_admin_level": 2}],
                "country_family_coverage": [{
                    "country_code": "FRA",
                    "candidate_admin_depth": 4,
                    "candidate_admin_status": "ready_for_acquisition",
                }],
            },
        ):
            payload = read_geometry_catalog(view="full")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["view"], "full_redirect")
        self.assertIn("/api/v1/geometry/catalog/download", payload["download_url"])
        self.assertNotIn("catalog", payload)

    def test_read_geometry_catalog_filters_candidate_products(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.load_geometry_catalog",
            return_value={
                "geometry_products": [
                    {"product_id": "active", "release_state": "published", "admin_coverage": {}},
                    {"product_id": "internal", "release_state": "candidate_blocked", "admin_coverage": {}},
                    {"product_id": "local_candidate", "release_state": "adopted_local_candidate", "admin_coverage": {}},
                ],
            },
        ):
            payload = read_geometry_catalog(view="products")

        self.assertEqual([item["product_id"] for item in payload["products"]], ["active"])
        self.assertEqual(payload["counts"]["geometry_products"], 1)
        self.assertEqual(payload["catalog_surface"], "published")

    def test_read_geometry_catalog_allows_wip_projection_only_for_local_loopback(self) -> None:
        catalog = {
            "geometry_products": [
                {"product_id": "active", "release_state": "published", "admin_coverage": {}},
                {"product_id": "internal", "release_state": "candidate_blocked", "admin_coverage": {}},
                {"product_id": "local_candidate", "release_state": "adopted_local_candidate", "admin_coverage": {}},
            ],
        }
        with (
            mock.patch("mapmover.routes.mcp.is_local_loopback_request", return_value=True),
            mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value=catalog),
        ):
            payload = read_geometry_catalog(view="products", read_wip=True)

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["catalog_surface"], "wip")
        self.assertEqual(
            [item["product_id"] for item in payload["products"]],
            ["active", "internal", "local_candidate"],
        )
        self.assertEqual(payload["counts"]["geometry_products"], 3)

    def retired_read_geometry_catalog_denies_wip_projection_for_hosted_callers(self) -> None:
        with (
            mock.patch("mapmover.routes.mcp.is_local_loopback_request", return_value=False),
            mock.patch("mapmover.runtime.reference_exchange.read_geometry_catalog") as reader,
        ):
            payload = _tool_call(
                self.client,
                "read_geometry_catalog",
                {"view": "full", "read_wip": True},
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["catalog_surface"], "published")
        self.assertEqual(payload["error"]["code"], "wip_geometry_catalog_not_available")
        reader.assert_not_called()

    def retired_read_geometry_catalog_logs_runtime_analytics(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.reference_exchange.read_geometry_catalog",
                return_value={
                    "ok": True,
                    "view": "products",
                    "counts": {"geometry_products": 3, "geometry_banks": 2},
                    "products": [],
                },
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(self.client, "read_geometry_catalog", {"view": "products"})

        self.assertTrue(payload["ok"])
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["source_id"], "read_geometry_catalog")
        self.assertEqual(analytics["capability_id"], "geometry_catalog_discovery")
        self.assertEqual(analytics["row_count"], 3)
        self.assertEqual(analytics["metadata"]["event"], "geometry_catalog_discovery")
        self.assertEqual(analytics["metadata"]["view"], "products")
        self.assertEqual(analytics["metadata"]["compute"]["input_count"], 1)
        self.assertEqual(analytics["metadata"]["compute"]["output_count"], 3)

    def retired_list_reference_systems_logs_runtime_analytics(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.reference_exchange.list_reference_systems",
                return_value={
                    "ok": True,
                    "systems": [{"system": "daedalmap.loc_id"}, {"system": "overlay_zcta"}],
                    "crosswalk_artifacts": [],
                },
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(self.client, "list_reference_systems")

        self.assertTrue(payload["ok"])
        analytics = analytics_mock.call_args.kwargs
        self.assertEqual(analytics["source_id"], "list_reference_systems")
        self.assertEqual(analytics["capability_id"], "reference_system_discovery")
        self.assertEqual(analytics["row_count"], 2)
        self.assertEqual(analytics["metadata"]["event"], "reference_system_discovery")
        self.assertEqual(analytics["metadata"]["system_count"], 2)
        self.assertEqual(analytics["metadata"]["compute"]["input_count"], 1)
        self.assertEqual(analytics["metadata"]["compute"]["output_count"], 2)
        self.assertIn("catalog_lookup_ms", analytics["metadata"]["compute"]["stage_ms"])

    def retired_list_reference_systems_denies_wip_on_hosted_request(self) -> None:
        payload = _tool_call(self.client, "list_reference_systems", {"read_wip": True})

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "wip_crosswalk_catalog_not_available")

    def retired_list_reference_systems_allows_wip_on_local_loopback(self) -> None:
        app = FastAPI()
        app.include_router(mcp_router)
        local_client = TestClient(app, client=("127.0.0.1", 50000))
        expected = {"ok": True, "systems": [], "crosswalks": [{"crosswalk_id": "candidate"}]}
        with mock.patch(
            "mapmover.runtime.reference_exchange.list_reference_systems", return_value=expected,
        ) as listing, mock.patch(
            "mapmover.routes.mcp.is_local_loopback_request", return_value=True,
        ):
            payload = _tool_call(
                local_client,
                "list_reference_systems",
                {"country_scope": "CAN", "include_crosswalks": True, "read_wip": True},
            )

        self.assertTrue(payload["ok"], payload)
        self.assertEqual(payload["systems"], [])
        self.assertEqual(payload["crosswalks"], expected["crosswalks"])
        listing.assert_called_once_with(country_scope="CAN", include_crosswalks=True, read_wip=True)

    def test_convert_reference_resolves_zip_to_loc_id_by_default(self) -> None:
        payload = _tool_call(
            self.client,
            "convert_reference",
            {
                "iso3": "USA",
                "from_system": "zip",
                "value": "00601",
                "target_admin_level": "admin_2",
                "limit": 2,
            },
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from"]["normalized_input"], "00601")
        self.assertEqual(payload["from"]["resolved_loc_id"], "USA-PR-001-POSTAL-00601")
        self.assertEqual(payload["from"]["match_type"], "reference_graph_alias")

    def test_convert_reference_selects_historical_identity_as_of_date(self) -> None:
        payload = _tool_call(
            self.client,
            "convert_reference",
            {"iso3": "GLOBAL", "from_system": "iso3166_3", "value": "YUG", "as_of": "2025"},
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from"]["resolved_loc_id"], "HIST-YUG-FRY")
        self.assertFalse(payload["from"]["valid_at_requested_time"])
        self.assertEqual(
            {row["loc_id"] for row in payload["from"]["lifecycle"]["present_day_descendants"]},
            {"SRB", "MNE"},
        )

    def test_identified_brazil_system_offers_selected_graph_conversion(self) -> None:
        payload = _tool_call(self.client, "identify_reference_system", {
            "country_scope": "BRA", "identifiers": ["1200013", "1200054"],
            "expected": {"system": "bra.ibge.mmd.2023.admin2"},
        })
        self.assertEqual(payload["status"], "matched")
        self.assertEqual(payload["recommended_binding"]["system"], "bra.ibge.mmd.2023.admin2")
        self.assertEqual(payload["next_call"]["tool"], "convert_reference")
        for arguments, expected_ids in (
            ({"value": "1200013"}, ["BRA-MMD-2023-A2-1200013"]),
            ({"items": [{"value": "1200013"}, {"value": "1200054"}]},
             ["BRA-MMD-2023-A2-1200013", "BRA-MMD-2023-A2-1200054"]),
        ):
            result = _tool_call(self.client, "convert_reference", {
                "iso3": "BRA", "from_system": "bra.ibge.mmd.2023.admin2", **arguments,
            })
            rows = result.get("results") if "items" in arguments else [result]
            self.assertEqual([row["results"][0]["value"] for row in rows], expected_ids)
            self.assertTrue(all(row["ok"] for row in rows))

    def test_identification_uses_selected_scope_when_sidecar_is_missing(self) -> None:
        with mock.patch("mapmover.runtime.reference_graph._graph_json", return_value=None):
            listing = list_reference_systems(country_scope="USA", lite_scope_only=True)
        self.assertTrue(listing["ok"])
        self.assertEqual(listing["metadata_source"], "selected_catalog")
        self.assertIn("admin_2",
                      {row["system"] for row in listing["systems"]})

    def test_identification_next_call_executes_on_admitted_system(self) -> None:
        payload = _tool_call(self.client, "identify_reference_system", {
            "country_scope": "USA", "identifiers": ["06037"],
            "expected": {"system": "us_census_geoid", "geo_level": "admin_2"},
        })
        call = payload["next_call"]
        self.assertEqual(call["tool"], "convert_reference")
        converted = _tool_call(self.client, call["tool"], call["arguments"])
        self.assertTrue(converted["ok"])
        self.assertEqual(converted["results"][0]["value"], "USA-CA-037")

    def test_unknown_identity_does_not_claim_missing_country_alias_index(self) -> None:
        result = _tool_call(self.client, "get_loc_id_info", {
            "loc_ids": ["CAN-BC", "NOT-A-LOC-ID"],
        })
        self.assertEqual(result["results"][0]["loc_id"], "CAN-BC")
        self.assertNotIn("error", result["results"][0])
        error = result["results"][1]["error"]
        self.assertIn(error["code"], {"not_found", "reference_route_unavailable"})
        self.assertNotIn("alias index", error["message"])

    def test_german_name_batch_preserves_valid_rows(self) -> None:
        for names in (["Koeln", "Bonn"], ["Koeln", "Bonn", "zzzz-not-a-real-place-927413"]):
            with self.subTest(names=names):
                payload = _tool_call(self.client, "convert_reference", {
                    "iso3": "DEU", "from_system": "admin_boundary",
                    "items": [{"value": name, "country_hint": "DEU"} for name in names],
                })
                self.assertEqual(payload["converted_count"], 2)
                self.assertEqual(payload["item_count"], len(names))
                self.assertEqual(payload["results"][0]["results"][0]["value"], "DEU-05-3")
                self.assertTrue(payload["results"][1]["ok"])
                if len(names) == 3:
                    self.assertFalse(payload["results"][2]["ok"])
                    self.assertEqual(payload["results"][2]["error"]["code"], "reference_not_found")

    def test_springfield_conversion_reports_ambiguity(self) -> None:
        payload = _tool_call(self.client, "convert_reference", {
            "iso3": "USA", "from_system": "admin_boundary", "value": "Springfield",
            "country_hint": "USA",
        })
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "reference_ambiguous")
        self.assertGreater(len(payload["from"]["candidates"]), 1)

    def test_convert_reference_accepts_item_batch_with_default_target(self) -> None:
        payload = _tool_call(
            self.client,
            "convert_reference",
            {
                "batch_id": "refs-1",
                "iso3": "USA",
                "from_system": "zip",
                "target_admin_level": "admin_2",
                "items": [
                    {"row_index": 1, "value": "00601"},
                    {"row_index": 2, "value": "not-a-real-zcta"},
                ],
            },
        )

        self.assertEqual(payload["batch_id"], "refs-1")
        self.assertEqual(payload["item_count"], 2)
        self.assertEqual(payload["results"][0]["row_index"], 1)
        self.assertTrue(payload["results"][0]["ok"])
        self.assertEqual(
            payload["results"][0]["from"]["resolved_loc_id"],
            "USA-PR-001-POSTAL-00601",
        )
        self.assertEqual(payload["converted_count"], 1)
        self.assertEqual(payload["unconverted_count"], 1)
        # The real analytics rows carry compute.input_count/output_count and
        # crosswalk_lookup_ms; other tests assert the shared shape with mocks.

    def test_convert_reference_batch_uses_one_set_based_runtime_call(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.convert_references_batch",
            return_value=[{"ok": True, "from": {"resolved_loc_id": "USA-PR-001"}}],
        ) as batch_mock:
            payload = _tool_call(
                self.client,
                "convert_reference",
                {"iso3": "USA", "from_system": "zip", "items": [{"value": "00601"}]},
            )

        self.assertEqual(payload["converted_count"], 1)
        batch_mock.assert_called_once()
        self.assertEqual(batch_mock.call_args.args[0][0]["value"], "00601")

    def test_convert_reference_passes_exact_crosswalk_id_to_runtime(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.convert_reference",
            return_value={"ok": True, "results": [{"value": "USA-PR-001"}]},
        ) as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "USA", "from_system": "zip", "value": "00601", "to_system": "admin_3", "crosswalk_id": "tract-a"},
            )
        self.assertTrue(payload["ok"])
        self.assertEqual(convert_mock.call_args.kwargs["crosswalk_id"], "tract-a")

    def test_convert_reference_rejects_mixed_scope_before_runtime(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_items") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "DEU", "from_system": "admin_boundary", "items": [
                    {"value": "Koeln", "country_hint": "DEU"},
                    {"value": "Kamloops", "iso3": "CAN", "country_hint": "CAN"},
                ]},
            )
        self.assertEqual(payload["error"]["code"], "mixed_scope_pack")
        convert_mock.assert_not_called()

    def test_convert_reference_requires_explicit_scope_before_runtime(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_item") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference", {"from_system": "zip", "value": "00601"},
            )
        self.assertEqual(payload["error"]["code"], "scope_pack_required")
        convert_mock.assert_not_called()

    def test_convert_reference_rejects_mixed_system_routes_before_runtime(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_items") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "USA", "items": [
                    {"from_system": "zip", "value": "00601"},
                    {"from_system": "us_census_geoid", "value": "72001"},
                ]},
            )
        self.assertEqual(payload["error"]["code"], "mixed_conversion_route")
        convert_mock.assert_not_called()

    def test_convert_reference_rejects_oversized_result_plan_before_runtime(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_items") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "USA", "from_system": "zip", "limit": 100,
                 "items": [{"value": "00601"} for _ in range(251)]},
            )
        self.assertEqual(payload["error"]["code"], "conversion_plan_too_large")
        convert_mock.assert_not_called()

    def test_convert_reference_rejects_foreign_loc_id_before_runtime(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_item") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "USA", "from_system": "loc_id", "value": "CAN-BC"},
            )
        self.assertEqual(payload["error"]["code"], "scope_value_mismatch")
        convert_mock.assert_not_called()

    def test_convert_reference_requires_marine_pack_for_marine_system(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_item") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "AUS", "from_system": "marine_eez", "value": "EEZ-AUS"},
            )
        self.assertEqual(payload["error"]["code"], "scope_system_mismatch")
        convert_mock.assert_not_called()

    def test_convert_reference_accepts_declared_global_pack(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.convert_reference",
            return_value={"ok": True, "results": [{"value": "AUS"}]},
        ) as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "GLOBAL", "from_system": "geoboundaries.code", "value": "AUS"},
            )
        self.assertTrue(payload["ok"])
        self.assertEqual(convert_mock.call_args.kwargs["iso3"], "GLOBAL")

    def test_convert_reference_global_pack_rejects_country_subregion(self) -> None:
        with mock.patch("mapmover.routes.mcp._convert_reference_item") as convert_mock:
            payload = _tool_call(
                self.client, "convert_reference",
                {"iso3": "GLOBAL", "from_system": "loc_id", "value": "USA-CA"},
            )
        self.assertEqual(payload["error"]["code"], "scope_value_mismatch")
        convert_mock.assert_not_called()

    def test_convert_reference_uses_per_tool_batch_limit_override(self) -> None:
        with mock.patch.dict("os.environ", {"MCP_TOOL_BATCH_LIMIT_CONVERT_REFERENCE": "1"}):
            payload = _tool_call(
                self.client,
                "convert_reference",
                {"iso3": "USA", "from_system": "zip", "items": [{"value": "00601"}, {"value": "00602"}]},
            )

        self.assertEqual(payload["limit"], 1)
        self.assertEqual(payload["item_count"], 2)
        self.assertEqual(payload["error"]["code"], "paid_bulk_unavailable")
        self.assertEqual(payload["limits"], {"free_batch_limit": 1, "paid_batch_limit": 2500})

    def test_convert_reference_normalizes_string_error(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.reference_exchange.convert_reference",
                return_value={"ok": False, "from_system": "zip", "input": "not-real", "error": "no crosswalk artifact found"},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "convert_reference",
                {"iso3": "USA", "from_system": "zip", "value": "not-real", "target_admin_level": "admin_2"},
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "not_found")
        self.assertEqual(payload["error"]["message"], "no crosswalk artifact found")
        self.assertEqual(analytics_mock.call_args.kwargs["error_code"], "not_found")

    def test_convert_reference_tool_composes_through_loc_id(self) -> None:
        payload = _tool_call(
            self.client,
            "convert_reference",
            {
                "iso3": "USA",
                "from_system": "zip",
                "value": "00601",
                "to_system": "nws_fire",
                "target_admin_level": "admin_2",
                "limit": 2,
            },
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["loc_id"], "USA-PR-001")
        self.assertTrue(payload["results"])
        self.assertEqual(payload["results"][0]["system"], "overlay_nws_fire_weather_zone")

    def test_convert_reference_tool_accepts_item_batch(self) -> None:
        payload = _tool_call(
            self.client,
            "convert_reference",
            {
                "batch_id": "conversions-1",
                "iso3": "USA",
                "from_system": "zip",
                "to_system": "nws_fire",
                "target_admin_level": "admin_2",
                "items": [
                    {"row_index": "a", "value": "00601"},
                    {"row_index": "b", "value": ""},
                ],
            },
        )

        self.assertEqual(payload["batch_id"], "conversions-1")
        self.assertEqual(payload["item_count"], 2)
        self.assertEqual(payload["results"][0]["row_index"], "a")
        self.assertTrue(payload["results"][0]["ok"])
        self.assertEqual(payload["results"][0]["loc_id"], "USA-PR-001")
        self.assertEqual(payload["converted_count"], 1)
        self.assertEqual(payload["unconverted_count"], 1)

    def test_convert_reference_batch_uses_one_set_based_runtime_call(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.convert_references_batch",
            return_value=[{"ok": True, "loc_id": "USA-PR-001", "results": []}],
        ) as batch_mock:
            payload = _tool_call(
                self.client,
                "convert_reference",
                {
                    "iso3": "USA",
                    "from_system": "zip",
                    "to_system": "nws_fire",
                    "items": [{"value": "00601"}],
                },
            )

        self.assertEqual(payload["converted_count"], 1)
        batch_mock.assert_called_once()
        self.assertEqual(batch_mock.call_args.args[0][0]["value"], "00601")

    def test_convert_reference_tool_normalizes_string_error(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.reference_exchange.convert_reference",
                return_value={"ok": False, "from_system": "zip", "input": "not-real", "to_system": "nws_fire", "error": "no crosswalk artifact found"},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "convert_reference",
                {"iso3": "USA", "from_system": "zip", "value": "not-real", "to_system": "nws_fire", "target_admin_level": "admin_2"},
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "not_found")
        self.assertEqual(payload["error"]["message"], "no crosswalk artifact found")
        self.assertEqual(analytics_mock.call_args.kwargs["error_code"], "not_found")

    def test_convert_reference_tool_rejects_empty_target_results(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock:
            payload = _tool_call(
                self.client,
                "convert_reference",
                {
                    "iso3": "USA",
                    "from_system": "zip",
                    "value": "10001",
                    "to_system": "huc",
                    "target_admin_level": "admin_2",
                    "limit": 2,
                },
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "unsupported_target_system")
        self.assertEqual(analytics_mock.call_args.kwargs["decision"], "deny")
        self.assertEqual(analytics_mock.call_args.kwargs["error_code"], "unsupported_target_system")

    def test_compare_geographies_tool_returns_graph_and_temporal_relationship(self) -> None:
        expected = {
            "ok": True,
            "temporal_relation": "coexistent",
            "spatial_relation": "overlaps",
            "relationship_basis": "selected_reference_graph",
            "geometry_loaded": False,
            "graph_evidence": [{"relationship_type": "overlaps", "source_area_share": 0.18}],
        }
        with (
            mock.patch("mapmover.runtime.geography_relationships.compare_geographies", return_value=expected) as compare_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "compare_geographies",
                {"left_loc_id": "USA-Z-90001", "right_loc_id": "USA-TRIBAL-1823", "as_of": "2025"},
            )

        self.assertEqual(payload["spatial_relation"], "overlaps")
        self.assertEqual(payload["graph_evidence"][0]["source_area_share"], 0.18)
        compare_mock.assert_called_once_with(
            "USA-Z-90001",
            "USA-TRIBAL-1823",
            as_of="2025",
            left_as_of=None,
            right_as_of=None,
            include_successors=True,
        )
        self.assertEqual(analytics_mock.call_args.kwargs["capability_id"], "geography_comparison")

    def test_compare_geographies_tool_accepts_pair_batch(self) -> None:
        with mock.patch(
            "mapmover.runtime.geography_relationships.compare_geographies_batch",
            return_value=[
                {"ok": True, "spatial_relation": "unknown"},
                {"ok": True, "spatial_relation": "unknown"},
            ],
        ) as compare_mock:
            payload = _tool_call(
                self.client,
                "compare_geographies",
                {
                    "batch_id": "relations-1",
                    "items": [
                        {"id": "one", "left_loc_id": "USA-Z-90001", "right_loc_id": "USA-TRIBAL-1823"},
                        {"id": "two", "left_loc_id": "USA-Z-10001", "right_loc_id": "USA-TRIBAL-1823"},
                    ],
                },
            )

        self.assertEqual(payload["batch_id"], "relations-1")
        self.assertEqual(payload["item_count"], 2)
        self.assertEqual(payload["compared_count"], 2)
        self.assertEqual([row["row_index"] for row in payload["results"]], ["one", "two"])
        compare_mock.assert_called_once()
        self.assertEqual(len(compare_mock.call_args.args[0]), 2)

    def test_compare_geographies_rejects_undeclared_and_mixed_inputs(self) -> None:
        for arguments in (
            {"left_loc_id": "USA", "right_loc_id": "CAN", "coordinates": [0, 0]},
            {"left_loc_id": "USA", "right_loc_id": "CAN", "items": [{"left_loc_id": "USA", "right_loc_id": "CAN"}]},
            {"items": [{"left_loc_id": "USA", "right_loc_id": "CAN", "geometry": True}]},
        ):
            with self.subTest(arguments=arguments):
                envelope = _mcp_call(self.client, "tools/call", {"name": "compare_geographies", "arguments": arguments})
                self.assertEqual(envelope["error"]["code"], -32602)

    def test_resolve_loc_id_scope_uses_geometry_index(self) -> None:
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.query_descendant_scope", return_value=None),
            mock.patch(
                "mapmover.runtime.geometry_tool_jobs.get_geometry_index",
                return_value={
                    "rows": [
                        {
                            "loc_id": "USA-CA-037",
                            "parent_id": "USA-CA",
                            "admin_level": 2,
                            "name": "Los Angeles County",
                            "bbox_min_lon": -119,
                            "bbox_min_lat": 33,
                            "bbox_max_lon": -117,
                            "bbox_max_lat": 35,
                            "centroid_lon": -118.25,
                            "centroid_lat": 34.05,
                        },
                        {"loc_id": "USA-CA-075", "parent_id": "USA-CA", "admin_level": 2, "name": "San Francisco County"},
                    ],
                    "count": 2,
                },
            ) as index_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_loc_id_scope",
                {"parent_loc_id": "USA-CA", "admin_level": "admin_2", "limit": 1},
            )

        index_mock.assert_called_once()
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["total_count"], 2)
        self.assertEqual(payload["returned_count"], 1)
        self.assertTrue(payload["truncated"])
        self.assertEqual(payload["loc_ids"], ["USA-CA-037"])

    def test_resolve_loc_id_scope_expands_country_to_counties(self) -> None:
        pd = __import__("pandas")
        base_rows = pd.DataFrame(
            [
                {"loc_id": "USA-MN-001", "parent_id": "USA-MN", "admin_level": 2, "name": "Aitkin County"},
                {"loc_id": "USA-MN-003", "parent_id": "USA-MN", "admin_level": 2, "name": "Anoka County"},
                {"loc_id": "USA-WY-001", "parent_id": "USA-WY", "admin_level": 2, "name": "Albany County"},
            ]
        )

        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.query_descendant_scope", return_value=None),
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_geometry_index", return_value={"rows": [], "count": 0}) as index_mock,
            mock.patch("mapmover.runtime.geometry_tool_jobs.load_country_parquet", return_value=base_rows) as base_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_loc_id_scope",
                {"parent_loc_id": "USA", "admin_level": "admin_2", "limit": 2},
            )

        index_mock.assert_called_once()
        base_mock.assert_called_once()
        self.assertEqual(base_mock.call_args.kwargs["admin_level"], 2)
        self.assertIn("loc_id", base_mock.call_args.kwargs["columns"])
        self.assertNotIn("geometry", base_mock.call_args.kwargs["columns"])
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["total_count"], 3)
        self.assertEqual(payload["returned_count"], 2)
        self.assertTrue(payload["truncated"])
        self.assertEqual(payload["loc_ids"], ["USA-MN-001", "USA-MN-003"])

    def test_resolve_loc_id_scope_pages_one_admin1_owned_deep_bank(self) -> None:
        direct = {
            "rows": [
                {"loc_id": "USA-TX-001-950100-1-000", "parent_id": "USA-TX-001-950100-1", "admin_level": 5, "name": "Block 1000"},
            ],
            "total_count": 668757,
            "single_bank": True,
        }
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_country_supported_deep_admin_levels", return_value=[4, 5]),
            mock.patch("mapmover.runtime.geometry_tool_jobs.query_descendant_scope", return_value=direct) as scope_mock,
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_geometry_index") as legacy_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_loc_id_scope",
                {"parent_loc_id": "USA-TX", "admin_level": "admin_5", "limit": 1},
            )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["total_count"], 668757)
        self.assertEqual(payload["returned_count"], 1)
        self.assertTrue(payload["truncated"])
        scope_mock.assert_called_once_with(
            "USA", "USA-TX", 5, bbox=None, limit=1, offset=0, count_only=False,
        )
        legacy_mock.assert_not_called()

    def test_resolve_loc_id_scope_rejects_unsupported_deep_country_level(self) -> None:
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_country_supported_deep_admin_levels", return_value=[]),
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_geometry_index") as index_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_loc_id_scope",
                {"parent_loc_id": "NGA", "admin_level": "admin_4", "limit": 5},
            )

        index_mock.assert_not_called()
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "unsupported_admin_level")

    def test_resolve_loc_id_scope_rejects_too_broad_deep_country_level(self) -> None:
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_country_supported_deep_admin_levels", return_value=[3, 4]),
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_geometry_index") as index_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(
                self.client,
                "resolve_loc_id_scope",
                {"parent_loc_id": "USA", "admin_level": "admin_4", "limit": 5},
            )

        index_mock.assert_not_called()
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "scope_too_broad")

    def test_estimate_geometry_package_uses_availability_preflight(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.geometry_tool_jobs.get_geometry_availability",
                return_value={"ok": True, "requested": 2, "available": 1, "missing": 1, "items": []},
            ) as availability_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock,
        ):
            payload = _tool_call(
                self.client,
                "estimate_geometry_package",
                {"loc_ids": ["USA-CA-037", "USA-NOPE"], "format": "geojson_gzip", "include_polygon": True},
            )

        availability_mock.assert_called_once_with(["USA-CA-037", "USA-NOPE"])
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["loc_id_count"], 2)
        self.assertEqual(payload["available_shape_count"], 1)
        self.assertEqual(payload["missing_shape_count"], 1)
        self.assertEqual(payload["create_call"]["tool"], "create_geometry_export")
        self.assertEqual(analytics_mock.call_args.kwargs["capability_id"], "geometry_package_estimate")
        self.assertEqual(analytics_mock.call_args.kwargs["metadata"]["compute"]["input_count"], 2)
        self.assertEqual(analytics_mock.call_args.kwargs["metadata"]["compute"]["estimated_transfer_bytes"], payload["estimated_transfer_bytes"])
        self.assertIn("runtime_ms", analytics_mock.call_args.kwargs["metadata"]["compute"]["stage_ms"])

    def test_create_geometry_export_inline_then_status(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.geometry_tool_jobs.get_geometry_references",
                return_value={"ok": True, "requested": 1, "available": 1, "missing": 0, "results": [{"loc_id": "USA-CA-037", "has_shape": True}]},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_geometry_export",
                {"loc_ids": ["USA-CA-037"], "include_polygon": False},
            )
            status = _tool_call(self.client, "get_job_status", {"job_id": created["job_id"]})

        self.assertTrue(created["ok"])
        self.assertEqual(created["status"], "completed")
        self.assertEqual(created["result"]["delivery_mode"], "inline")
        self.assertEqual(created["next_call"]["tool"], "get_job_status")
        self.assertEqual(created["next_call"]["arguments"]["job_id"], created["job_id"])
        self.assertEqual(status["job_id"], created["job_id"])
        self.assertEqual(status["status"], "completed")

    def test_hosted_geometry_export_uses_estimate_quote_and_settles_actual_meter(self) -> None:
        reserved_quote = {
            "quote_id": "geoquote_test",
            "tool_name": "create_geometry_export",
            "capability_id": "geometry_export",
            "pricing_version": "test-v1",
            "quantity": 2,
            "charge_units": 2,
            "amount_usdc_base_units": 18000,
        }
        estimate = {"ok": True, "quote_id": "geoquote_test", "quote": reserved_quote}
        allow = (
            "allow",
            {
                "status": "allow",
                "context": {"request_fingerprint": "fp-1", "caller_binding": "caller-1"},
                "settlement": {"settlement_id": "settle-1"},
            },
        )
        geometry_result = {
            "ok": True,
            "requested": 2,
            "available": 1,
            "missing": 1,
            "results": [{"ok": True, "loc_id": "USA-CA-037", "has_shape": True}],
        }
        with mock.patch.dict("os.environ", {"COMMERCIAL_ACCESS_ENABLED": "1"}, clear=False):
            with (
                mock.patch("mapmover.routes.mcp._tool_paid_bulk_enforced", return_value=True),
                mock.patch("mapmover.runtime.geometry_tool_jobs.estimate_geometry_package", return_value=estimate),
                mock.patch("mapmover.routes.mcp._commercial_access_decision", return_value=allow) as authorize_mock,
                mock.patch("mapmover.runtime.geometry_tool_jobs.get_geometry_references", return_value=geometry_result),
                mock.patch(
                    "mapmover.routes.mcp.settle_commercial_access",
                    return_value=(True, {"status": "allow", "context": {"account_credit": {"charged_micro_usd": 14000}}}),
                ) as settle_mock,
                mock.patch("mapmover.routes.mcp.log_api_query_event"),
            ):
                created = _tool_call(
                    self.client,
                    "create_geometry_export",
                    {"loc_ids": ["USA-CA-037", "USA-NOPE"], "include_polygon": True},
                )

        self.assertTrue(created["ok"])
        self.assertEqual(authorize_mock.call_args.kwargs["pricing_quote"], reserved_quote)
        actual = settle_mock.call_args.kwargs["actual_pricing"]
        self.assertEqual(actual["amount_usdc_base_units"], 14000)
        self.assertEqual(settle_mock.call_args.kwargs["meter_receipt"]["successful_items"], 1)

    def test_hosted_create_challenge_does_not_execute(self) -> None:
        estimate = {
            "ok": True,
            "quote_id": "convquote_test",
            "quote": {
                "quote_id": "convquote_test",
                "tool_name": "create_conversion_job",
                "capability_id": "conversion_job",
                "pricing_version": "test-v1",
                "quantity": 1,
                "charge_units": 1,
                "amount_usdc_base_units": 12000,
            },
        }
        challenge = ("challenge", {"status": "challenge", "context": {"pricing": estimate["quote"]}, "challenge": {"opaque": True}})
        with mock.patch.dict("os.environ", {"COMMERCIAL_ACCESS_ENABLED": "1"}, clear=False):
            with (
                mock.patch("mapmover.routes.mcp._tool_paid_bulk_enforced", return_value=True),
                mock.patch("mapmover.runtime.geometry_tool_jobs.estimate_conversion_job", return_value=estimate),
                mock.patch("mapmover.routes.mcp._commercial_access_decision", return_value=challenge),
                mock.patch("mapmover.runtime.geometry_tool_jobs.create_conversion_job") as execute_mock,
                mock.patch("mapmover.routes.mcp.log_api_query_event"),
            ):
                payload = _tool_call(
                    self.client,
                    "create_conversion_job",
                    {"items": [{"value": "00601"}]},
                )
        self.assertTrue(payload["payment_required"])
        self.assertEqual(payload["error"]["code"], "payment_required")
        execute_mock.assert_not_called()

    def test_large_geometry_export_returns_explicit_v0_limit(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "create_geometry_export",
                {"loc_ids": [f"USA-TEST-{index:03d}" for index in range(251)], "format": "geojson"},
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "bounded_inline_limit_exceeded")
        self.assertEqual(payload["inline_limit"], 250)
        self.assertEqual(payload["guidance"]["action"], "use_download_or_custom_builder")
        self.assertFalse(payload["clarification"]["required"])

    def test_geometry_export_format_is_real_geojson_gzip(self) -> None:
        geometry_result = {
            "ok": True,
            "requested": 1,
            "available": 1,
            "missing": 0,
            "results": [{"ok": True, "loc_id": "USA-CA-037", "name": "Los Angeles", "has_shape": True, "geometry": {"type": "Point", "coordinates": [-118.2, 34.0]}}],
        }
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.get_geometry_references", return_value=geometry_result),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_geometry_export",
                {"loc_ids": ["USA-CA-037"], "format": "geojson_gzip", "output_name": "la-shape"},
            )

        artifact = created["artifact"]
        decoded = gzip.decompress(base64.b64decode(artifact["content_base64"]))
        feature_collection = json.loads(decoded)
        self.assertEqual(artifact["filename"], "la-shape.geojson.gz")
        self.assertEqual(feature_collection["type"], "FeatureCollection")
        self.assertEqual(feature_collection["features"][0]["properties"]["loc_id"], "USA-CA-037")

    def test_geometry_export_retry_is_idempotent_by_request_id(self) -> None:
        with (
            mock.patch(
                "mapmover.runtime.geometry_tool_jobs.get_geometry_references",
                return_value={"ok": True, "requested": 1, "available": 1, "missing": 0, "results": []},
            ),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            arguments = {
                "request_id": "geometry-export-idempotency-test",
                "loc_ids": ["USA-CA-037"],
                "include_polygon": False,
            }
            first = _tool_call(self.client, "create_geometry_export", arguments)
            retry = _tool_call(self.client, "create_geometry_export", arguments)
            conflict = _tool_call(
                self.client,
                "create_geometry_export",
                {**arguments, "loc_ids": ["USA-NY-061"]},
            )

        self.assertEqual(retry["job_id"], first["job_id"])
        self.assertEqual(retry["created_at"], first["created_at"])
        self.assertEqual(retry["next_call"], first["next_call"])
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["error"]["code"], "idempotency_conflict")

    def test_conversion_estimate_and_inline_create(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            estimate = _tool_call(
                self.client,
                "estimate_conversion_job",
                {"from_system": "zip", "target_admin_level": "admin_2", "items": [{"value": "00601"}, {"value": "not-real"}]},
            )
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {"from_system": "zip", "target_admin_level": "admin_2", "items": [{"row_index": 1, "value": "00601"}]},
            )

        self.assertTrue(estimate["ok"])
        self.assertEqual(estimate["row_count"], 2)
        self.assertEqual(estimate["create_call"]["tool"], "create_conversion_job")
        self.assertTrue(created["ok"])
        self.assertEqual(created["status"], "completed")
        self.assertEqual(created["next_call"]["arguments"]["job_id"], created["job_id"])
        self.assertEqual(created["result"]["row_count"], 1)
        self.assertEqual(created["result"]["converted_count"], 1)

    def test_conversion_estimate_preserves_declared_row_count_with_sample_items(self) -> None:
        """A bounded sample must not replace the dataset's declared row count."""
        estimate = estimate_conversion_job(
            {
                "from_system": "zip",
                "target_admin_level": "admin_2",
                "row_count": 85154,
                "items": [{"value": "00601"}] * 12,
            }
        )

        self.assertEqual(estimate["row_count"], 85154)
        self.assertEqual(estimate["sampled_rows"], 12)
        self.assertIsNotNone(estimate["identifier_check"])
        self.assertEqual(estimate["recommended_delivery_mode"], "not_available_in_v0")
        self.assertFalse(estimate["within_execution_limit"])

    def test_conversion_estimate_uses_at_most_default_32_sample_rows(self) -> None:
        estimate = estimate_conversion_job(
            {"from_system": "zip", "items": [{"value": "00601"}] * 40}
        )

        self.assertEqual(estimate["sampled_rows"], 32)

    def test_conversion_estimate_extrapolates_actual_sample_resolution(self) -> None:
        resolved = {"ok": True, "resolved_loc_id": "USA-PR-001"}
        unresolved = {"ok": False, "error": {"code": "not_found"}}
        with mock.patch(
            "mapmover.runtime.geometry_tool_jobs.resolve_references_batch",
            return_value=[resolved, resolved, unresolved],
        ):
            estimate = estimate_conversion_job(
                {
                    "from_system": "zip",
                    "row_count": 300,
                    "items": [{"value": "00601"}, {"value": "00602"}, {"value": "never-match"}],
                }
            )

        self.assertEqual(estimate["sampled_rows"], 3)
        self.assertEqual(estimate["estimated_resolvable_rows"], 200)
        self.assertEqual(estimate["estimated_error_rows"], 100)
        self.assertEqual(estimate["identifier_check"]["status"], "partial")
        self.assertEqual(estimate["identifier_check"]["resolvable_rows"], 2)

    def test_conversion_estimate_create_call_is_valid_create_payload(self) -> None:
        """The estimate's suggested call must not carry estimate-only row_count."""
        estimate = estimate_conversion_job(
            {
                "from_system": "zip",
                "row_count": 2,
                "items": [{"value": "00601"}, {"value": "00602"}],
            }
        )

        self.assertIsNotNone(estimate["create_call"])
        create_arguments = estimate["create_call"]["arguments"]
        self.assertNotIn("row_count", create_arguments)
        # This validates the same payload shape consumed by the execution contract.
        created = _tool_call(self.client, "create_conversion_job", create_arguments)
        self.assertTrue(created["ok"])

    def test_identify_reference_system_local_loopback_bypasses_hosted_item_cap(self) -> None:
        identifiers = [f"{index:011d}" for index in range(101)]
        with (
            mock.patch("mapmover.routes.mcp.is_local_loopback_request", return_value=True),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(self.client, "identify_reference_system", {"identifiers": identifiers, "country_scope": "USA"})

        self.assertNotEqual((payload.get("error") or {}).get("code"), "too_many_items")
        self.assertEqual(payload.get("identifier_count"), 101)

    def test_identify_reference_system_requires_country_before_runtime(self) -> None:
        with mock.patch("mapmover.runtime.reference_identification.identify_reference_system") as identify:
            payload = _tool_call(self.client, "identify_reference_system", {"identifiers": ["06037"]})
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "country_scope_required")
        identify.assert_not_called()

    def test_create_conversion_job_local_loopback_bypasses_hosted_cap(self) -> None:
        items = [{"value": "00601"} for _ in range(7501)]
        completed = {"ok": True, "status": "completed", "result": {"row_count": len(items)}}
        with (
            mock.patch("mapmover.routes.mcp.is_local_loopback_request", return_value=True),
            mock.patch("mapmover.runtime.geometry_tool_jobs.create_conversion_job", return_value=completed) as create_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            payload = _tool_call(self.client, "create_conversion_job", {"from_system": "zip", "items": items})

        self.assertTrue(payload["ok"])
        self.assertIsNone(create_mock.call_args.kwargs["inline_limit"])

    def test_local_loopback_removes_geometry_job_and_scope_limits(self) -> None:
        successful = {"ok": True, "status": "completed"}
        cases = (
            ("resolve_loc_id_scope", {"parent_loc_id": "USA", "admin_level": "admin_1"}, "resolve_loc_id_scope", "default_limit"),
            ("estimate_geometry_package", {"loc_ids": ["USA-CA"]}, "estimate_geometry_package", "execution_limit"),
            ("create_geometry_export", {"loc_ids": ["USA-CA"]}, "create_geometry_export", "inline_limit"),
            ("estimate_conversion_job", {"from_system": "zip", "items": [{"value": "00601"}]}, "estimate_conversion_job", "execution_limit"),
        )
        for tool_name, arguments, runtime_name, limit_argument in cases:
            with self.subTest(tool_name=tool_name):
                with (
                    mock.patch("mapmover.routes.mcp.is_local_loopback_request", return_value=True),
                    mock.patch(f"mapmover.runtime.geometry_tool_jobs.{runtime_name}", return_value=successful) as runtime_mock,
                    mock.patch("mapmover.routes.mcp.log_api_query_event"),
                ):
                    payload = _tool_call(self.client, tool_name, arguments)

                self.assertTrue(payload["ok"])
                self.assertIsNone(runtime_mock.call_args.kwargs[limit_argument])


    def test_large_conversion_returns_explicit_v0_limit(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "create_conversion_job",
                {"from_system": "zip", "items": [{"row_index": index, "value": "00601"} for index in range(7501)]},
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "bounded_inline_limit_exceeded")
        self.assertEqual(payload["inline_limit"], 7500)
        self.assertEqual(payload["guidance"]["action"], "use_download_or_custom_builder")

    def test_conversion_csv_preserves_spreadsheet_columns_and_adds_loc_id(self) -> None:
        fake = {
            "ok": True,
            "resolved_loc_id": "USA-CA-073-000100",
            "resolved_family": "admin_boundary",
            "admin_level": "admin_3",
            "match_type": "exact_identifier_crosswalk",
            "source_vintage": "census_2020",
        }
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=[fake]),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "from_system": "census_geoid",
                    "items": [{"row_index": 7, "value": "06073000100", "data": {"population": 1234, "label": "Tract A"}}],
                    "output_format": "csv",
                    "output_name": "cleaned-census",
                },
            )

        artifact = created["artifact"]
        self.assertEqual(artifact["filename"], "cleaned-census.csv")
        self.assertIn("population", artifact["content"])
        self.assertIn("loc_id", artifact["content"])
        self.assertIn("USA-CA-073-000100", artifact["content"])
        self.assertIsNone(created["result"]["output_rows"])

    def test_conversion_json_rows_preserves_spreadsheet_columns(self) -> None:
        fake = {
            "ok": True,
            "resolved_loc_id": "USA-CA-073-000100",
            "resolved_family": "admin_boundary",
            "admin_level": "admin_3",
            "match_type": "exact_identifier_crosswalk",
            "source_vintage": "census_2020",
        }
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=[fake]),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "from_system": "census_geoid",
                    "items": [{"value": "06073000100", "data": {"population": 1234}}],
                    "output_format": "json_rows",
                },
            )

        row = created["result"]["output_rows"][0]
        self.assertEqual(row["population"], 1234)
        self.assertEqual(row["loc_id"], "USA-CA-073-000100")
        self.assertEqual(row["admin_level"], "admin_3")
        self.assertEqual(set(row), {"population", "row_index", "loc_id", "admin_level"})
        self.assertIsNone(created["artifact"])

    def test_large_conversion_coalesces_distinct_crosswalk_requests(self) -> None:
        items = [{"value": f"postal-{index:03d}"} for index in range(25)]
        batched = [
            {"ok": True, "resolved_loc_id": f"USA-CA-{index:03d}", "match_type": "crosswalk_overlap"}
            for index in range(25)
        ]
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=batched) as batch_mock,
            mock.patch("mapmover.runtime.geometry_tool_jobs._run_conversion_row") as single_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {"from_system": "postal_area", "items": items, "output_format": "json_rows"},
            )

        self.assertEqual(created["result"]["converted_count"], 25)
        batch_mock.assert_called_once()
        single_mock.assert_not_called()

    def test_conversion_job_uses_batch_converter_for_target_system(self) -> None:
        items = [{"value": f"postal-{index:03d}"} for index in range(25)]
        batched = [
            {
                "ok": True,
                "loc_id": f"USA-CA-{index:03d}",
                "to_system": "admin.native_id",
                "results": [{"system": "admin.native_id", "value": f"county-{index:03d}"}],
            }
            for index in range(25)
        ]
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.convert_references_batch", return_value=batched) as batch_mock,
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch") as resolve_mock,
            mock.patch("mapmover.runtime.geometry_tool_jobs._run_conversion_row") as single_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "from_system": "postal_area",
                    "to_system": "admin.native_id",
                    "items": items,
                    "output_format": "json_rows",
                },
            )

        self.assertEqual(created["result"]["converted_count"], 25)
        batch_mock.assert_called_once()
        self.assertEqual(len(batch_mock.call_args.args[0]), 25)
        resolve_mock.assert_not_called()
        single_mock.assert_not_called()

    def test_conversion_parquet_is_readable(self) -> None:
        import pyarrow.parquet as pq

        fake = {"ok": True, "resolved_loc_id": "USA-CA-073-000100"}
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=[fake]),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "from_system": "census_geoid",
                    "items": [{"value": "06073000100", "data": {"population": 1234}}],
                    "output_format": "parquet",
                },
            )

        artifact = created["artifact"]
        table = pq.read_table(io.BytesIO(base64.b64decode(artifact["content_base64"])))
        row = table.to_pylist()[0]
        self.assertEqual(row["population"], 1234)
        self.assertEqual(row["loc_id"], "USA-CA-073-000100")

    def test_identify_reference_system_and_bound_conversion_deduplicate_geoids(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event") as analytics_mock:
            identified = _tool_call(
                self.client,
                "identify_reference_system",
                {
                    "identifiers": ["06073000100", "06073000201"],
                    "expected": {"system": "census_geoid", "geo_level": "tract", "vintage": "2020"},
                    "country_scope": "USA",
                },
            )
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "geography_binding": identified["recommended_binding"],
                    "items": [
                        {"row_index": 1, "value": "06073000100"},
                        {"row_index": 2, "value": "06073000100"},
                        {"row_index": 3, "value": "06073000201"},
                    ],
                },
            )

        self.assertEqual(identified["status"], "matched")
        self.assertNotIn("geometry_available_count", identified["candidates"][0])
        self.assertEqual(analytics_mock.call_args_list[0].kwargs["capability_id"], "reference_system_identification")
        self.assertEqual(created["result"]["distinct_geography_count"], 2)
        self.assertEqual(created["result"]["converted_count"], 3)
        self.assertTrue(created["result"]["resolution_plan"]["deduplicate_by_identifier"])
        self.assertEqual(created["result"]["results"][0]["resolved_loc_id"], "USA-CA-073-000100")
        self.assertEqual(created["result"]["results"][1]["row_index"], 2)
        conversion_analytics = analytics_mock.call_args_list[1].kwargs
        conversion_metadata = conversion_analytics["metadata"]
        self.assertEqual(conversion_metadata["reference_system"], "us_census_geoid")
        self.assertEqual(conversion_metadata["country_scope"], "USA")
        self.assertEqual(conversion_metadata["admin_level"], "admin_3")
        self.assertEqual(conversion_metadata["reference_vintage"], "2020")
        self.assertEqual(conversion_metadata["converted_count"], 3)
        self.assertEqual(conversion_metadata["distinct_geography_count"], 2)
        self.assertEqual(conversion_metadata["duplicates_collapsed"], 1)

    def test_bound_conversion_executes_once_per_distinct_geography(self) -> None:
        fake = {"ok": True, "resolved_loc_id": "USA-CA-073-000100"}
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=[fake, fake]) as resolver_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "geography_binding": {"mode": "reference", "system": "census_geoid", "geo_level": "tract", "vintage": "2020", "country_scope": "USA"},
                    "items": [{"value": "06073000100"}, {"value": "06073000100"}, {"value": "06073000201"}],
                },
            )

        resolver_mock.assert_called_once()
        self.assertEqual(len(resolver_mock.call_args.args[0]), 2)
        self.assertEqual(created["result"]["distinct_geography_count"], 2)

    def test_bound_conversion_delivers_partial_success_and_meters_only_matches(self) -> None:
        matched = {
            "ok": True,
            "resolved_loc_id": "USA-NC-185",
            "admin_level": "admin_2",
            "match_type": "admin_spine_exact",
        }
        unmatched = {
            "ok": False,
            "error": {
                "code": "admin_spine_match_not_found",
                "message": "identifier did not match the selected country admin spine",
            },
        }
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=[matched, unmatched]) as resolver_mock,
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "geography_binding": {
                        "mode": "reference",
                        "system": "census_geoid",
                        "geo_level": "county",
                        "vintage": "2020",
                        "country_scope": "USA",
                    },
                    "items": [
                        {"row_index": 1, "value": "37185", "data": {"name": "Warren"}},
                        {"row_index": 2, "value": "09110", "data": {"name": "Connecticut exception"}},
                    ],
                    "output_format": "json_rows",
                },
            )

        resolver_mock.assert_called_once()
        self.assertTrue(created["ok"])
        self.assertEqual(created["result"]["converted_count"], 1)
        self.assertEqual(created["result"]["error_count"], 1)
        self.assertEqual(created["result"]["meter_receipt"]["successful_items"], 1)
        self.assertEqual(created["result"]["meter_receipt"]["unresolved_items"], 1)
        self.assertEqual(created["result"]["meter_receipt"]["successful_distinct_items"], 1)
        self.assertEqual(created["result"]["output_rows"][0]["loc_id"], "USA-NC-185")
        self.assertIsNone(created["result"]["output_rows"][1]["loc_id"])
        self.assertIn("did not match", created["result"]["output_rows"][1]["error"])

    def test_conversion_meter_charges_successful_rows_after_deduplication(self) -> None:
        matched = {"ok": True, "resolved_loc_id": "USA-NC-185", "admin_level": "admin_2"}
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_references_batch", return_value=[matched]),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            created = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "from_system": "census_geoid",
                    "items": [{"value": "37185"} for _ in range(250)],
                    "output_format": "json_rows",
                },
            )

        meter = created["result"]["meter_receipt"]
        self.assertEqual(meter["successful_items"], 250)
        self.assertEqual(meter["successful_distinct_items"], 1)
        self.assertEqual(meter["duplicate_items_collapsed"], 249)
        self.assertEqual(meter["charge_units"], 3)

    def test_identify_reference_system_enforces_public_identifier_cap(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "identify_reference_system",
                {"identifiers": [f"{index:011d}" for index in range(101)], "country_scope": "USA"},
            )

        self.assertEqual(payload["error"]["code"], "too_many_items")
        self.assertEqual(payload["limit"], 100)

    def test_bound_conversion_rejects_unavailable_vintage(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "create_conversion_job",
                {
                    "geography_binding": {"mode": "reference", "system": "census_geoid", "geo_level": "tract", "vintage": "2010", "country_scope": "USA"},
                    "items": [{"value": "06073000100"}],
                },
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "unsupported_geography_binding")

    def test_natural_language_tool_arguments_return_translation_guidance(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "identify_reference_system",
                {"question": "Are these 2020 census tract GEOIDs: 02013000100 and 02016000100?", "country_scope": "USA"},
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "identifiers_required")
        self.assertEqual(payload["warnings"][0]["code"], "strict_input_contract")
        self.assertEqual(payload["guidance"]["action"], "translate_then_retry")
        self.assertEqual(payload["clarification"]["questions"][0]["maps_to"], "identifiers")

    def test_conversion_contract_rejects_prose_and_unknown_row_fields(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            payload = _tool_call(
                self.client,
                "estimate_conversion_job",
                {
                    "from_system": "census_geoid",
                    "question": "Please match my Census data",
                    "items": [{"value": "01001", "population": 58764}],
                },
            )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "invalid_conversion_contract")
        self.assertEqual(payload["error"]["unknown_arguments"], ["question"])
        self.assertEqual(payload["error"]["item_errors"][0]["unknown_arguments"], ["population"])
        self.assertEqual(payload["guidance"]["action"], "translate_then_retry")
        self.assertFalse(payload["clarification"]["required"])


if __name__ == "__main__":
    unittest.main()


def test_geometry_help_uses_only_available_point_and_shape_workflows():
    import mcp_tool_help_shared as help_module
    exposed = ["get_tool_help", "get_catalog", "get_geography", "resolve_point", "get_loc_id_info", "convert_reference", "identify_reference_system", "compare_geographies"]
    free = help_module.geometry_topic_help_payload(available_tool_names=exposed)
    serialized = json.dumps(free)
    assert "resolve_deep_point" not in serialized
    assert "get_shape" not in serialized
    full = help_module.geometry_topic_help_payload(available_tool_names=exposed + ["resolve_deep_point", "get_shape"])
    assert "partitioned_deep_points_across_multiple_regions" in json.dumps(full)
    assert "known_loc_ids_to_shapes" in json.dumps(full)
