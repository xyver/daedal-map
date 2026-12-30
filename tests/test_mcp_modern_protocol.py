"""Dual-era MCP endpoint: modern 2026-07-28 stateless requests and unchanged
legacy initialize-handshake behavior on the same /mcp routes."""
from __future__ import annotations

import base64
import json
import unittest
from unittest import mock

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from mapmover.routes.mcp import (
    ADVERTISED_PROTOCOL_VERSIONS,
    MCP_MODERN_PROTOCOL_VERSION,
    META_SERVER_INFO,
    _public_shape_item,
    router as mcp_router,
)

MODERN = MCP_MODERN_PROTOCOL_VERSION


def test_passthrough_trace_matches_usage_without_logging_arbitrary_values():
    from types import SimpleNamespace
    from mapmover.routes import mcp

    with mock.patch.object(mcp, "log_api_query_event") as log, \
            mock.patch.object(mcp, "request_caller_identity"), \
            mock.patch.object(mcp, "get_client_ip", return_value="127.0.0.1"):
        for tool in ("get_event", "resolve_bbox", "resolve_deep_bbox"):
            generated = f"mcp-{tool}-0123456789ab"
            for trace, supplied in [(generated, False), ("untrusted", False), (generated, True)]:
                request = SimpleNamespace(state=SimpleNamespace(analytics_request_id=trace if supplied else None),
                                          headers={})
                response = JSONResponse({"result": {"structuredContent": {"request_id": trace}}})
                log.reset_mock()
                mcp._log_passthrough_data_helper(request, tool_name=tool, started_at=0, response=response)
                log.assert_called_once()
                recorded = log.call_args.kwargs["request_id"]
                assert (recorded == trace) == (trace == generated and not supplied)


def test_shape_bbox_has_a_consistent_coordinate_order():
    canonical = [-63.8, 44.5, -63.5, 44.8]
    for bounds in (canonical, dict(zip(("xmin", "ymin", "xmax", "ymax"), canonical))):
        assert _public_shape_item({"bbox": bounds}) == {"bbox": canonical}


def test_global_administrative_labels_repair_reversible_utf8_misdecode():
    from mapmover.runtime.global_admin_spine_policy import global_admin_display_name

    expected = "Regi\u00f3n Metropolitana de Santiago"
    assert global_admin_display_name(expected.encode("utf-8").decode("latin1")) == expected
    assert global_admin_display_name("S\u00c3O PAULO") == "S\u00c3O PAULO"
    assert global_admin_display_name("Paris") == "Paris"


def test_point_facades_list_the_exact_dated_handoff_tool():
    from mapmover.mcp_facade_catalog import PRODUCT_FACADE_TOOL_NAMES, STATIC_UTILITY_FACADE_IDS, _facade_tools

    facades = [None, *sorted(PRODUCT_FACADE_TOOL_NAMES.keys() | STATIC_UTILITY_FACADE_IDS)]
    for facade in facades:
        tools = {item["name"] for item in _facade_tools(facade)}
        if "resolve_point" in tools:
            assert "resolve_deep_point" in tools, facade or "umbrella"


def test_connector_pricing_and_routes_are_reviewed_together():
    """Review discovery, direct-call guards, help URLs and directory scans together."""
    from contracts.tool_access import TOOL_ACCESS_REGISTRY
    from mapmover.mcp_facade_catalog import _facade_tools, _facade_tool_names

    shared = {"get_tool_help", "get_catalog", "get_pack"}
    bridges = {"list_bridges", "get_bridge", "query_bridge"}
    geography = {
        "get_geography", "resolve_deep_point", "resolve_bbox", "resolve_deep_bbox",
        "get_loc_id_info", "identify_dataset_geography", "identify_reference_system",
        "compare_geographies",
    }
    bulk = {"resolve_point", "convert_reference"}
    material = {"get_shape"}
    packs = {"get_data", "get_event"}
    # An authored price alone never authorizes publication.
    unpublished = {
        "resolve_loc_id_scope", "estimate_geometry_package", "estimate_conversion_job",
        "get_job_status", "get_live_earthquake_events", "get_live_volcano_events",
    }
    expected = {
        "free": shared | bridges | geography | unpublished | {"prepare_research_corpus"},
        "paid_bulk_x402_base_usdc": bulk | {"create_geometry_export", "create_conversion_job"},
        "by_material": material,
        "by_pack": packs,
    }
    assert {name: spec["pricing"] for name, spec in TOOL_ACCESS_REGISTRY.items()} == {
        name: price for price, names in expected.items() for name in names
    }, "Pricing changed. Review route membership and free execution guards before release."
    routes = {
        "geography": shared | bridges | geography | bulk | material,
        "data": shared | packs,
        "bridges": {"get_tool_help"} | bridges,
    }
    routes["free"] = routes["geography"] | routes["data"]
    routes["free/data"] = routes["data"]
    routes["research"] = routes["data"] | {"prepare_research_corpus", "get_loc_id_info", "resolve_point", "resolve_deep_point", "convert_reference", "compare_geographies"}
    routes["free/research"] = routes["research"]
    routes["geometry"] = routes["free/geometry"] = routes["free/geography"] = routes["geography"] - {"get_pack"}
    for route, names in routes.items():
        assert _facade_tool_names(route) == names, route
        assert {tool["name"] for tool in _facade_tools(route)} == names, route


def _modern_meta(version: str = MODERN, *, capabilities: bool = True) -> dict:
    meta = {
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientInfo": {"name": "claude-ai", "version": "1.0"},
    }
    if capabilities:
        meta["io.modelcontextprotocol/clientCapabilities"] = {}
    return meta


def _modern_headers(method: str, name: str | None = None, version: str = MODERN) -> dict:
    headers = {"MCP-Protocol-Version": version, "Mcp-Method": method}
    if name is not None:
        headers["Mcp-Name"] = name
    return headers


def test_public_tool_examples_validate_on_each_facade():
    from jsonschema import Draft202012Validator
    from mapmover.mcp_facade_catalog import _facade_tools

    for facade in (None, "data", "free", "geometry", "geography", "bridges", "free/data", "free/geography", "research", "free/research"):
        for tool in _facade_tools(facade):
            schema = tool["inputSchema"]
            assert tool["title"] and tool["annotations"]["title"] == tool["title"]
            assert schema["examples"], tool["name"]
            for example in schema["examples"]:
                Draft202012Validator(schema).validate(example)
            if tool["name"] == "resolve_point":
                validator = Draft202012Validator(schema)
                assert not validator.is_valid({"scope_id": "MARINE", "lat": 1, "lon": 2})
                assert validator.is_valid({"scope_id": "GLOBAL", "lat": 1, "lon": 2})


def test_pack_discovery_respects_price_license_and_publication():
    from contracts.access_policy import DEFAULT_POLICY
    from mapmover.mcp_facade_catalog import hosted_pack_access

    material = {"permission": "paid", "hosted_access": {"publication_ready": True}}
    row = {"pack_id": "example", "paid_data_calls": True, "material_policy": material}
    with mock.patch("contracts.access_policy.load_access_policy", return_value=DEFAULT_POLICY):
        assert hosted_pack_access(row) == {"get_pack": "free", "get_data": "metered"}
        material["permission"] = "free"
        assert hosted_pack_access(row)["get_data"] == "free"
        material["hosted_access"]["publication_ready"] = False
        assert hosted_pack_access(row)["get_data"] == "blocked"
        assert hosted_pack_access(None)["get_data"] == "unverified"


class ModernProtocolTests(unittest.TestCase):
    def setUp(self) -> None:
        env = mock.patch.dict("os.environ", {"MCP_LIVE_TOOL_RATE_LIMIT": "10000"}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        # The tool rate limiter is process-wide; keep these calls out of the
        # shared test-client budget that other suites rely on.
        limiter = mock.patch("mapmover.routes.mcp._live_tool_rate_limit_response", return_value=None)
        limiter.start()
        self.addCleanup(limiter.stop)
        self.captured: dict = {}
        app = FastAPI()

        @app.middleware("http")
        async def capture(request, call_next):
            response = await call_next(request)
            self.captured = dict(getattr(request.state, "analytics_metadata", {}) or {})
            return response

        app.include_router(mcp_router)
        self.client = TestClient(app)

    def _modern(self, method: str, params: dict | None = None, *, path: str = "/mcp/free",
                headers: dict | None = None, name: str | None = None, rpc_id="m-1"):
        params = dict(params or {})
        params.setdefault("_meta", _modern_meta())
        body = {"jsonrpc": "2.0", "method": method, "params": params}
        if rpc_id is not None:
            body["id"] = rpc_id
        return self.client.post(path, headers=headers or _modern_headers(method, name), json=body)

    def test_free_data_discovery_keeps_event_calls_on_the_free_route(self):
        from mapmover.mcp_facade_catalog import hosted_pack_access
        row = {"pack_id": "events", "product_policy": {"pricing": "free", "query_profile": "event_data"},
               "material_policy": {"permission": "free", "hosted_access": {"publication_ready": True}}}
        self.assertEqual(hosted_pack_access(row, facade="free/data")["get_event_endpoint"], "/mcp/free/data")
        self.assertEqual(hosted_pack_access(row)["get_event_endpoint"], "/mcp/data")
        with mock.patch("mapmover.routes.mcp._api_catalog_pack", return_value=None):
            result = self._modern("tools/call", {"name": "get_event", "arguments": {"pack_id": "unknown"}},
                                  path="/mcp/free/data", name="get_event").json()["result"]
            self.assertEqual(result["structuredContent"]["error"]["code"], "free_pack_required")

    def test_event_map_examples_through_mcp(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        import pandas as pd
        from shapely.geometry import box
        from contracts.mcp_tool_help import TOOL_GUIDANCE
        from mapmover.runtime import event_payload_service as detail

        summary, polygon = TOOL_GUIDANCE["get_event"]["examples"][-2:]
        row = {"pack_id": "earthquakes", "product_policy": {"pricing": "free", "query_profile": "event_data"},
               "material_policy": {"permission": "free", "hosted_access": {"publication_ready": True}}}
        def call(args, path="/mcp/free/data"):
            return self._modern("tools/call", {"name": "get_event", "arguments": args},
                                path=path, name="get_event").json()

        with TemporaryDirectory() as tmp, mock.patch("mapmover.routes.mcp._api_catalog_pack", return_value=row), \
                mock.patch("mapmover.routes.mcp._pack_material_effective_access", return_value={"allow": True, "client_geometry": True}):
            data = Path(tmp) / "data"
            events = data / "sources/earthquakes_events/events.parquet"
            events.parent.mkdir(parents=True)
            event_id = summary["event_id"]
            pd.DataFrame([dict(event_id=event_id, year=1994, magnitude=6.7)]).to_parquet(events)
            folder = data / "packs/earthquakes/data/map_inputs"
            folder.mkdir(parents=True)
            layer = dict(event_id=event_id, basis=polygon["footprint_basis"], mmi_floor=6)
            pd.DataFrame([dict(**layer, area_km2=12., part="a", row_group=0, row_offset=0)]).to_parquet(
                folder / "event_lookup.parquet")
            pd.DataFrame([dict(**layer, geometry=box(1, 2, 3, 4).wkb)]).to_parquet(folder / "a.parquet")
            candidate = dict(pack_id="earthquakes", source_id="earthquakes_events", parquet_path=events)
            with mock.patch.object(detail, "_get_exact_event_candidates", return_value=[candidate]):
                for path in ("/mcp/free/data", "/mcp/data"):
                    basic = call({k: summary[k] for k in ("pack_id", "source_id", "event_id")}, path)["result"]["structuredContent"]
                    self.assertIn("event", basic)
                    self.assertNotIn("geometry", basic)
                    info = call(summary, path)["result"]["structuredContent"]["geometry"]
                    self.assertIsNone(info["geometry"])
                    self.assertIn("footprint_basis", info["map_hint"])
                    self.assertEqual(info["layers"][0]["area_km2"], 12.)
                    self.assertEqual(info["layers"][0]["basis"], polygon["footprint_basis"])
                    shape = call(polygon, path)["result"]["structuredContent"]["geometry"]
                    self.assertEqual(shape["geometry"]["features"][0]["geometry"]["type"], "Polygon")
                with mock.patch("mapmover.routes.mcp._pack_material_effective_access",
                                return_value={"allow": True, "client_geometry": False}):
                    for mode in ("footprint", "current", "timeline"):
                        denied = call(dict(summary, geometry_mode=mode))["result"]["structuredContent"]
                        self.assertEqual(denied["error"]["code"], "material_access_blocked")
                    compact = call(summary)["result"]["structuredContent"]
                    self.assertIsNone(compact["geometry"]["geometry"])
                    self.assertIn("restricts", compact["geometry"]["map_hint"])
                missing = call(dict(polygon, footprint_basis="unknown"))["result"]["structuredContent"]["geometry"]
                self.assertEqual(missing["kind"], "none")
                self.assertIn("footprint_summary", missing["map_hint"])
                for invalid in (dict(summary, include=[]), dict(summary, footprint_basis="a"),
                                dict(polygon, footprint_basis=" "), dict(polygon, pack_id="tsunamis")):
                    self.assertEqual(call(invalid)["error"]["code"], -32602)

    def test_list_bridges_title_matches_facade_scope(self):
        for path in ("/mcp/geometry", "/mcp/free/geometry", "/mcp/free/geography",
                     "/mcp/free", "/mcp/bridges"):
            with self.subTest(path=path):
                tools = self._modern("tools/list", path=path).json()["result"]["tools"]
                tool = next(t for t in tools if t["name"] == "list_bridges")
                types = tool["inputSchema"]["properties"]["type"]["enum"]
                if path in ("/mcp/free", "/mcp/bridges"):
                    self.assertIn("remote_data", types)
                    title = "List Identity and Index Bridges"
                else:
                    self.assertEqual(types, ["identity"])
                    title = "List Geographic Identity Bridges"
                self.assertEqual(tool["title"], title)
                self.assertEqual(tool["annotations"]["title"], title)

    def test_free_geometry_alias_preserves_tool_contract(self):
        def tools(scope):
            return self._modern("tools/list", path="/mcp/free/" + scope).json()["result"]["tools"]

        self.assertEqual(tools("geography"), tools("geometry"))

    def test_split_free_discovery_and_attribution(self):
        from mapmover.routes.system import router as system_router
        app = FastAPI()
        app.include_router(system_router)
        app.include_router(mcp_router)
        client = TestClient(app)
        for scope, catalog, count in (("data", "data", 5), ("research", "data", 11), ("geography", "geometry", 16), ("geometry", "geometry", 16)):
            path = f"/mcp/free/{scope}"
            info = client.get(path).json()
            self.assertEqual(info["serverInfo"]["name"], f"com.daedalmap/free-{scope}")
            self.assertEqual(len(info["tools"]), count)
            card = client.get(f"/.well-known{path}/server-card.json").json()
            self.assertEqual(card["pricing"]["model"], "free")
            self.assertEqual(card["authentication"]["type"], "none")
            self.assertEqual(card["serverInfo"]["name"], info["serverInfo"]["name"])
            self.assertEqual([t["name"] for t in card["tools"]], info["tools"])
            manifest = client.get(path + "/server.json").json()
            self.assertTrue(manifest["remotes"][0]["url"].endswith(path))
            init = client.post(path, json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                               "params": {"protocolVersion": "2025-06-18"}}).json()
            self.assertEqual(init["result"]["serverInfo"], info["serverInfo"])
            response = self._modern("tools/list", path=path + "?registry=claude&entry=code&pack_id=free")
            tools = {t["name"]: t for t in response.json()["result"]["tools"]}
            self.assertEqual(set(tools), set(info["tools"]))
            self.assertEqual(tools["get_catalog"]["inputSchema"]["properties"]["catalog"]["enum"], [catalog])
            self.assertEqual(self.captured["mcp_product"], "geography" if scope == "geometry" else scope)
            self.assertEqual(self.captured["mcp_facade_pack_id"], "free/" + scope)
            self.assertEqual(self.captured["mcp_source_registry"], "claude")
            self.assertEqual(self.captured["mcp_entry"], "code")
            self.assertTrue(self.captured["mcp_free_only"])
            self._modern("tools/list", path=path + "?entry=private-value")
            self.assertNotIn("mcp_entry", self.captured)
            resources = self._modern("resources/list", path=path).json()["result"]["resources"]
            uris = {r["uri"] for r in resources}
            self.assertIn("daedalmap://docs/loc-id", uris)
            self.assertEqual("daedalmap://catalog" in uris, scope not in {"geography", "geometry"})
            if scope in {"geography", "geometry"}:
                self.assertEqual(self._modern("prompts/list", path=path).json()["result"]["prompts"], [])
                denied = self._modern("resources/read", {"uri": "daedalmap://catalog"}, path=path)
                self.assertIn("error", denied.json())
        self.assertEqual(client.get("/mcp/free/unknown").status_code, 404)
        self.assertEqual(client.get("/mcp/free/server.json").json()["name"], "com.daedalmap/free")

    def test_research_corpus_is_explicit_and_endpoint_scoped(self):
        from mapmover.routes import mcp

        def call(path, pairs):
            return self._modern("tools/call", {"name": name, "arguments": {"sources": pairs}},
                                path=path, name=name).json()

        name = "prepare_research_corpus"
        pairs = [{"pack_id": "first", "source_id": "alpha"}, {"pack_id": "second", "source_id": "beta"}]
        catalog = {"generated_at": "2026-12-01", "packs": [
            {"pack_id": "first", "sources": [{"source_id": "alpha"}]},
            {"pack_id": "second", "source_ids": ["beta"]}]}
        with mock.patch.object(mcp, "load_api_catalog", return_value=catalog), \
             mock.patch.object(mcp, "supports_mcp", return_value=True), \
             mock.patch.object(mcp, "hosted_pack_access", side_effect=lambda row:
                               {"get_data": "free" if row["pack_id"] == "first" else "metered"}):
            for path in ("/mcp", "/mcp/free", "/mcp/data", "/mcp/free/data", "/mcp/geometry"):
                self.assertEqual(call(path, pairs)["error"]["code"], -32601)
            free = "/mcp/free/research"
            result = call(free, pairs[:1])["result"]["structuredContent"]
            self.assertEqual(result["allowed_source_ids"], ["alpha"])
            self.assertEqual(call("/mcp/research", pairs)["result"]["structuredContent"]["allowed_source_ids"],
                             ["alpha", "beta"])
            for rows, code in [(pairs, "pack_unavailable"), ([], "invalid_corpus"),
                               (pairs[:1]*2, "duplicate_source"), ([{"pack_id": "first", "source_id": "beta"}],
                                                                "source_not_verified")]:
                result = call(free, rows)["result"]
                self.assertTrue(result["isError"])
                self.assertEqual(result["structuredContent"]["error"]["code"], code)
                self.assertNotIn("allowed_source_ids", result["structuredContent"])
            help_result = self._modern("tools/call", {"name": "get_tool_help", "arguments": {"tool_name": name}},
                                       path=free, name="get_tool_help").json()["result"]["structuredContent"]
            self.assertEqual(help_result["tool_name"], name)
            self.assertTrue(help_result["examples"])

    def test_directory_attribution_preserves_access_scope(self):
        for product, route in (("research", "free/research"), ("geometry", "geometry")):
            for entry in ("directory", "code", "api"):
                self._modern("tools/list", path=f"/mcp/{route}?registry=claude&entry={entry}")
                self.assertEqual(self.captured["mcp_product"], product)
                self.assertEqual(self.captured["mcp_facade_pack_id"], route)
                self.assertEqual(self.captured["mcp_source_registry"], "claude")
                self.assertEqual(self.captured["mcp_entry"], entry)
                self.assertEqual(self.captured["mcp_free_only"], product == "research")

    def test_geometry_product_keeps_preparation_separate(self):
        path = "/mcp/geometry"
        tools = {t["name"]: t for t in self._modern("tools/list", path=path).json()["result"]["tools"]}
        self.assertEqual(self.captured["mcp_product"], "geometry")
        self.assertEqual(self.client.get(path).json()["serverInfo"]["title"], "DaedalMap Geometry")
        self.assertTrue({"identify_dataset_geography", "get_shape", "resolve_bbox", "query_bridge"} <= set(tools))
        self.assertFalse({"get_data", "get_pack", "prepare_research_corpus"} & set(tools))
        self.assertEqual(tools["get_catalog"]["inputSchema"]["properties"]["catalog"]["enum"], ["geometry"])
        for name, args in [("get_catalog", {"catalog": "data"}), ("list_bridges", {"type": "remote_data"})]:
            self.assertIn("error", self._modern("tools/call", {"name": name, "arguments": args},
                                                path=path, name=name).json())

    def test_research_place_to_cited_data_stays_on_one_connection(self):
        from contracts.access_policy import DEFAULT_POLICY
        from starlette.responses import JSONResponse

        row = {"pack_id": "sample", "source_ids": ["observed"], "paid_data_calls": True, "data_types": ["events"],
               "material_policy": {"permission": "paid", "hosted_access": {"publication_ready": True}}}
        catalog = {"packs": [row]}
        detail = {**row, "catalog": "data", "detail": "sources", "citation": "Example survey",
                  "sources": [{"source_id": "observed", "metric_ids": ["value"]}]}
        for path in ("/mcp/research", "/mcp/free/research"):
            def call(name, **arguments):
                reply = self._modern("tools/call", {"name": name, "arguments": arguments},
                                     path=path, name=name).json()
                self.assertNotIn("error", reply)
                self.assertFalse(reply["result"].get("isError"), str(reply["result"])[:450])
                return reply["result"]["structuredContent"]

            with (
                mock.patch("mapmover.runtime.reference_exchange.convert_reference",
                           return_value={"ok": True, "results": [{"loc_id": "CAN"}]}),
                mock.patch("mapmover.routes.mcp.load_api_catalog", return_value=catalog),
                mock.patch("mapmover.mcp_facade_catalog.load_api_catalog", return_value=catalog),
                mock.patch("mapmover.routes.mcp.load_api_pack_detail", return_value=row),
                mock.patch("mapmover.routes.mcp.mcp_full_pack_detail", return_value=detail),
                mock.patch("mapmover.routes.mcp._pack_material_effective_access",
                           return_value={"allow": True, "publication_cleared": True}),
                mock.patch("mapmover.routes.mcp._free_pack_ids", return_value={"sample"}),
                mock.patch("contracts.access_policy.load_access_policy", return_value={**DEFAULT_POLICY, "mode": "launch_free"}),
                mock.patch("mapmover.routes.mcp.execute_query_dataset_payload",
                           return_value=JSONResponse({"rows": [{"value": 9}], "citation": "Example survey"})) as read,
            ):
                place = call("convert_reference", iso3="GLOBAL", from_system="admin_text", value="Canada")
                loc_id = place["results"][0]["loc_id"]
                directory = call("get_catalog", catalog="data")
                self.assertTrue(directory["packs"], (path, directory))
                pack = directory["packs"][0]
                self.assertEqual(pack["hosted_access"]["get_event_endpoint"], path)
                sources = call("get_pack", pack_id=pack["pack_id"])
                pair = {"pack_id": pack["pack_id"], "source_id": sources["sources"][0]["source_id"]}
                corpus = call("prepare_research_corpus", sources=[pair])
                result = call("get_data", **pair, allowed_source_ids=corpus["allowed_source_ids"],
                              metrics=["value"], filters={"region_ids": [loc_id]})
                self.assertEqual(result["citation"], sources["citation"])
                self.assertEqual(result["rows"], [{"value": 9}])
                read.assert_awaited_once()
                self.assertEqual(read.await_args.args[1]["filters"]["region_ids"], ["CAN"])

    def test_research_restriction_and_policy(self):
        from mapmover.mcp_facade_catalog import _facade_tools

        for path in ("/mcp/free/research", "/mcp/research"):
            def call(name, args):
                return self._modern("tools/call", {"name": name, "arguments": args},
                                    path=path, name=name).json()
            tools = {t["name"]: t for t in self._modern("tools/list", path=path).json()["result"]["tools"]}
            self.assertIn("allowed_source_ids", tools["get_data"]["inputSchema"]["properties"])
            self.assertEqual(tools["get_catalog"]["inputSchema"]["properties"]["catalog"]["enum"], ["data"])
            overview = call("get_tool_help", {})["result"]["structuredContent"]
            self.assertIn("allowed_source_ids", overview["research_workflow"])
            for name in tools:
                help_row = call("get_tool_help", {"tool_name": name})["result"]["structuredContent"]
                self.assertEqual(help_row["available_on_facades"], [path])
                self.assertEqual(help_row["input_schema"], tools[name]["inputSchema"])
                self.assertTrue(set(help_row["recommended_next_calls"]) <= set(tools))
                if name == "get_pack":
                    self.assertIn("prepare_research_corpus", help_row["recommended_next_calls"])
            self.assertEqual(set(overview["available_tools"]), set(tools))
            self.assertEqual(call("get_catalog", {"catalog": "geometry"})["error"]["code"], -32602)
            for scope, source, code in [
                ([], "a", "invalid_source_boundary"), (None, "a", "invalid_source_boundary"),
                ("a", "a", "invalid_source_boundary"), (["a", "a"], "a", "invalid_source_boundary"),
                (["a", {}], "a", "invalid_source_boundary"), (["abc"], None, "missing_query_source"),
                (["abc"], "ab", "source_outside_boundary"), (["abc"], "ABC", "source_outside_boundary")
            ]:
                result = call("get_data", {"pack_id": "demo", "source_id": source, "allowed_source_ids": scope})
                self.assertEqual(result["error"]["data"]["error"]["code"], code)
            with mock.patch("mapmover.routes.mcp._execute_paid_tool", return_value=JSONResponse({"ok": True})) as execute:
                args = {"pack_id": "demo", "source_id": "a", "allowed_source_ids": ["a", "b"]}
                if path == "/mcp/free/research":
                    with mock.patch("mapmover.routes.mcp._pack_material_effective_access",
                                    return_value={"settlement_required": True}):
                        self.assertIn("free_pack_required", str(call("get_data", args)))
                        self.assertIn("free_pack_required", str(call("get_data", {"pack_id": "demo"})))
                    execute.assert_not_called()
                    with mock.patch("mapmover.routes.mcp._pack_material_effective_access",
                                    return_value={"allow": True, "publication_cleared": True}), \
                         mock.patch("mapmover.routes.mcp._free_pack_ids", return_value={"demo"}), \
                         mock.patch("mapmover.routes.mcp.free_facade_data_row_limit", return_value=20):
                        self.assertIn("free_facade_limit_exceeded", str(call("get_data", dict(args, limit=21))))
                        execute.assert_not_called()
                        call("get_data", args)
                        self.assertEqual(execute.await_args.args[2], {"pack_id": "demo", "source_id": "a", "limit": 20})
                else:
                    call("get_data", args)
                    self.assertEqual(execute.await_args.args[2], {"pack_id": "demo", "source_id": "a"})
                    self.assertTrue(self.captured["research_source_bounded"])
                    call("get_data", {"pack_id": "demo"})
                    self.assertFalse(self.captured["research_source_bounded"])
        for surface in ("free", "free/data", "data"):
            self.assertNotIn("allowed_source_ids", next(t for t in _facade_tools(surface)
                             if t["name"] == "get_data")["inputSchema"]["properties"])

    def test_split_free_scope_and_charges(self):
        def call(scope, name, args):
            return self._modern("tools/call", {"name": name, "arguments": args},
                                path="/mcp/free/" + scope, name=name).json()

        for scope, name in (("data", "resolve_point"), ("geography", "get_data"),
                            ("geometry", "get_data"), ("geometry", "get_pack"), ("geography", "get_pack"), ("data", "get_shape")):
            self.assertEqual(call(scope, name, {})["error"]["code"], -32601)
        for scope, catalog in (("data", "geometry"), ("geography", "data"), ("geometry", "data")):
            self.assertEqual(call(scope, "get_catalog", {"catalog": catalog})["error"]["code"], -32602)
            help_data = call(scope, "get_tool_help", {})["result"]["structuredContent"]
            for workflow in help_data["workflows"]:
                step = workflow["next_call"]
                if step["tool"] == "get_catalog":
                    self.assertNotEqual(step["arguments"]["catalog"], catalog)
                self.assertNotEqual(step["arguments"].get("type"), "remote_data")
        self.assertIn("error", call("geometry", "list_bridges", {"type": "remote_data"}))
        self.assertIn("error", call("geography", "list_bridges", {"type": "remote_data"}))
        with mock.patch("mapmover.routes.mcp.execute_query_dataset_payload") as execute, (
            mock.patch("mapmover.routes.mcp._authorize_paid_batch_tool")
        ) as authorize:
            with mock.patch("mapmover.routes.mcp._pack_material_effective_access",
                            return_value={"settlement_required": True}):
                result = call("data", "get_data", {"pack_id": "paid"})
                self.assertEqual(result["result"]["structuredContent"]["error"]["code"], "free_pack_required")
            with mock.patch("mapmover.routes.mcp._pack_material_effective_access",
                            return_value={"allow": True, "publication_cleared": True}), (
                mock.patch("mapmover.routes.mcp._free_pack_ids", return_value={"wdi"})
            ), mock.patch("mapmover.routes.mcp.free_facade_data_row_limit", return_value=7):
                result = call("data", "get_data", {"pack_id": "wdi", "limit": 8})
                data = result["result"]["structuredContent"]
                self.assertEqual(data["guidance"]["action"], "reduce_query_scope")
                self.assertIn("1 to 7", data["error"]["message"])
                self.assertNotIn("retry_after", data)
                self.assertEqual(result["result"]["structuredContent"]["error"]["code"], "free_facade_limit_exceeded")
                result = call("data", "get_pack", {"pack_id": "paid"})
                self.assertEqual(result["result"]["structuredContent"]["error"]["code"], "free_pack_required")
            with mock.patch("mapmover.routes.mcp._tool_batch_item_limit", return_value=1):
                for scope in ("geography", "geometry"):
                    result = call(scope, "resolve_point", {"points": [{"lat": 1, "lon": 2}] * 2})
                    self.assertEqual(result["result"]["structuredContent"]["error"]["code"], "free_facade_limit_exceeded")
            execute.assert_not_called()
            authorize.assert_not_called()

    def test_pack_discovery_access_and_large_roster_expansion(self):
        from contracts.access_policy import DEFAULT_POLICY
        from contracts.mcp_data_contract import data_tool_output_schema
        from jsonschema import Draft202012Validator

        row = {"pack_id": "sample", "paid_data_calls": True, "data_types": ["events"],
               "material_policy": {"permission": "paid", "hosted_access": {"publication_ready": True}}}
        catalog = {"packs": [row]}
        roster = {"pack_id": "sample", "catalog": "data", "detail": "sources",
                  "citation": "retain", "quick_start": {"query": "retain"},
                  "sources": [{"source_id": "one", "metric_count": 3000, "metric_ids": ["field"] * 3000}]}

        def call(name, **arguments):
            reply = self._modern("tools/call", {"name": name, "arguments": arguments},
                                 path="/mcp/data", name=name).json()
            if "error" in reply:
                return reply
            payload = reply["result"]["structuredContent"]
            Draft202012Validator(data_tool_output_schema(name)).validate(payload)
            return payload

        with (
            mock.patch("mapmover.routes.mcp.load_api_catalog", return_value=catalog),
            mock.patch("mapmover.mcp_facade_catalog.load_api_catalog", return_value=catalog),
            mock.patch("mapmover.routes.mcp.load_api_pack_detail", return_value=row),
            mock.patch("mapmover.routes.mcp.mcp_full_pack_detail", return_value=roster),
            mock.patch("contracts.access_policy.load_access_policy", return_value={**DEFAULT_POLICY, "mode": "launch_free"}),
        ):
            access = call("get_catalog", catalog="data")["packs"][0]["hosted_access"]
            assert access["get_data"] == access["get_event"] == "free"
            assert access["waiver"] == "launch_free"
            assert access["get_event_endpoint"] == "/mcp/data"
            summary = call("get_pack", pack_id="sample")
            assert summary["hosted_access"] == access
            assert summary["sources"] == [{"source_id": "one", "metric_count": 3000}]
            assert summary["citation"] == "retain" and summary["quick_start"] == roster["quick_start"]
            full = call("get_pack", **summary["full_call"]["arguments"])
            assert full["sources"] == roster["sources"]
            assert call("get_pack", pack_id="sample", detail="full", search="field")["error"]["code"] == -32602
            assert call("get_pack", pack_id="sample", detail="bad")["error"]["code"] == -32602

    def test_point_default_preserves_scope_and_marine_requires_family(self):
        from fastapi.responses import JSONResponse

        with (mock.patch("mapmover.routes.mcp._marine_point_routes", return_value=({"water_body"}, False)),
              mock.patch("mapmover.runtime.marine_geometry.global_point_banks", return_value=[]),
              mock.patch("mapmover.routes.mcp._execute_point_lookup_tool",
                         return_value=JSONResponse({"result": {"ok": True}})) as lookup):
            for scope, coordinates in (("GLOBAL", {"lat": 1, "lon": 2}),
                                       ("CAN", {"points": [{"lat": 49, "lon": -123}]})):
                self._modern("tools/call", {"name": "resolve_point", "arguments": {"scope_id": scope, **coordinates}},
                             name="resolve_point")
                sent = lookup.await_args.args[1]
                assert (sent["point_scope_id"], sent["family"]) == (scope, "administrative")
            for extra in ({"scope_id": "MARINE"}, {"scope_id": "CAN", "family": ""}):
                response = self._modern("tools/call", {"name": "resolve_point", "arguments": {
                    **extra, "lat": 1, "lon": 2}}, name="resolve_point")
                assert response.json()["result"]["structuredContent"]["error"]["code"] == "point_family_required"
            assert lookup.await_count == 2

    # --- discovery ------------------------------------------------------------

    def test_marine_contacts_keep_each_direction_and_edition(self):
        import hashlib
        import pyarrow as pa
        import pyarrow.parquet as pq
        from mapmover.runtime import marine_country_crosswalk as water

        country, sea = "CAN-NU-6204-030", "MARINE-XON-MRG24018"
        row = dict(country_id=country, marine_id=sea, country_name="Baffin", water_name="Hudson Bay",
                   layer="a3",year=2001,first_y=2001,last_y=2001,country_source="Admin",country_edition_year=2001,
                   marine_source="SeaVoX v19",marine_publication_year=2023)
        rows = [row,dict(row,marine_id="MARINE-XON",water_name="Arctic Ocean"),
                dict(row,year=None,first_y=None,last_y=None,country_id="CAN-HYDRO",layer="canvec",
                     country_edition_year=2019,country_name="Water feature"),
                dict(row,year=2026,country_name="Qikiqtaaluk",country_edition_year=2026,first_y=2026,last_y=2026)]
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(rows).replace_schema_metadata({
            "contract":"marine_country_intersections_v1","snapshot":"fixture"}),sink)
        data = sink.getvalue().to_pybytes()
        record = dict(years=[2001,2026],prefixes=["CAN"],country_geometry_release="test",
                      snapshot_sha256="fixture",rows=4,sha256=hashlib.sha256(data).hexdigest())
        selector = dict(marine_geometry_release="fixture",countries={"CAN":record})
        water._partition.cache_clear()
        self.addCleanup(water._partition.cache_clear)

        def call(**options):
            arguments = dict(loc_ids=[country,sea],connection_family="marine_country",
                             connection_group="overlaps",**options)
            response = self._modern("tools/call", {"name":"get_loc_id_info","arguments":arguments},
                                    path="/mcp/geography",name="get_loc_id_info")
            return response.json()["result"]["structuredContent"]["results"]

        with mock.patch.object(water,"_selector",return_value=selector), mock.patch.object(
                water,"read_artifact_bytes",return_value=data):
            forward, reverse = call(as_of="2001-06-01")
            assert forward["connection_count"] == 2 and forward["weight_basis"] is None
            assert reverse["connections"][0]["name"] == "Baffin"
            assert reverse["connections"][1]["country_edition_year"] == 2019
            assert call()[1]["connection_count"] == 2
            assert reverse["connections"][0]["marine_publication_year"] == 2023
            assert call()[1]["connections"][0]["name"] == "Qikiqtaaluk"
            assert call(as_of="2000-01-01")[0]["error"]["code"] == "unsupported_edition"
            assert call(min_overlap_share=.1)[0]["error"]["code"] == "invalid_crosswalk_filter"
            record["sha256"] = "0"*64
            assert call()[0]["error"]["code"] == "crosswalk_unavailable"

    def test_global_country_connection_keeps_directional_weights_and_exact_alias_separate(self):
        import pandas as pd
        from types import SimpleNamespace

        global_id, native_id = "CAN-G100-G200", "CAN-ON-3520"
        digest = "a" * 64
        pointer = {
            "schema_version": 1, "global_geometry_release": "1.2.0", "area_crs": "EPSG:6933",
            "countries": {"CAN": {"country_geometry_release": "can_fixture", "global_unit": "Economic region",
                                  "country_unit": "Census division", "sha256": digest,
                                  "path": f"geometry/global/crosswalks/country_admin2/objects/{digest}/CAN.parquet"}},
        }
        frame = pd.DataFrame([{"source_loc_id": global_id, "target_loc_id": native_id, "source_name": "Toronto region",
                               "target_name": "Toronto", "source_area_share": .08, "target_area_share": .94,
                               "intersection_area": 10.0}])
        with (
            mock.patch("mapmover.runtime.global_country_crosswalk._selector", return_value=pointer),
            mock.patch("mapmover.runtime.global_country_crosswalk.artifact_ref", return_value=SimpleNamespace(uri="s3://test/a")),
            mock.patch("mapmover.runtime.global_country_crosswalk.run_df", return_value=frame),
            mock.patch("mapmover.runtime.global_country_crosswalk.administrative_loc_id_aliases", return_value={}),
        ):
            response = self._modern("tools/call", {"name": "get_loc_id_info", "arguments": {
                "loc_ids": [global_id, native_id], "connection_group": "overlaps",
                "connection_family": "global_country_admin",
            }}, path="/mcp/geography", name="get_loc_id_info")
        results = response.json()["result"]["structuredContent"]["results"]
        assert [item["exact_id_alias"] for item in results] == [None, None]
        assert [item["connections"][0]["loc_id"] for item in results] == [native_id, global_id]
        assert [item["connections"][0]["share_of_queried_place"] for item in results] == [.08, .94]

    def test_power_admin1_accepts_cached_schemas_and_stringified_inputs(self) -> None:
        pack_id = "nasa_power_imerg_precipitation"
        selectors = [
            ({"indexed_admin1": "MEX"}, 0, 100),
            ({"indexed_admin1": {"country": "MEX"}}, 0, 100),
            ({"indexed_admin1": '{"country":"MEX","offset":2,"limit":3}'}, 2, 3),
            ({"search": "admin1:MEX"}, 0, 100),
            ({"search": "admin1:MEX:2:3"}, 2, 3),
        ]
        config = object()
        with (
            mock.patch("mapmover.runtime.nasa_power.configured_pack", return_value=config),
            mock.patch("mapmover.runtime.nasa_power.indexed_admin1_page",
                       return_value={"country": "MEX", "regions": []}) as listing,
        ):
            for selector, offset, limit in selectors:
                with self.subTest(selector=selector):
                    response = self._modern("tools/call", {
                        "name": "get_pack", "arguments": {"pack_id": pack_id, **selector},
                    }, name="get_pack")
                    self.assertEqual(response.json()["result"]["structuredContent"]["country"], "MEX")
                    listing.assert_called_with(pack_id, config, "MEX", offset, limit)
        response = self._modern("tools/call", {
            "name": "get_pack", "arguments": {"pack_id": pack_id, "indexed_admin1": "[object Object]"},
        }, name="get_pack")
        error = response.json()["error"]
        self.assertEqual(error["code"], -32602)
        self.assertEqual(error["data"]["received_type"], "str")
        self.assertEqual(error["data"]["received_value"], "[object Object]")
        self.assertIn("Received str: '[object Object]'", error["message"])

    def test_server_discover_advertises_both_eras_with_cache_hints(self) -> None:
        response = self._modern("server/discover")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["MCP-Protocol-Version"], MODERN)
        result = response.json()["result"]
        self.assertEqual(result["resultType"], "complete")
        self.assertEqual(result["supportedVersions"], ADVERTISED_PROTOCOL_VERSIONS)
        self.assertEqual(result["supportedVersions"][0], MODERN)
        self.assertIn("2025-06-18", result["supportedVersions"])
        self.assertEqual(set(result["capabilities"]), {"tools", "resources", "prompts"})
        self.assertIn("name", result["_meta"][META_SERVER_INFO])
        self.assertTrue(result["instructions"])
        self.assertGreater(result["ttlMs"], 0)
        self.assertEqual(result["cacheScope"], "public")
        self.assertNotIn("Mcp-Session-Id", response.headers)

    def test_modern_tools_list_is_complete_cacheable_and_identifies_server(self) -> None:
        response = self._modern("tools/list")
        self.assertEqual(response.status_code, 200)
        result = response.json()["result"]
        self.assertEqual(result["resultType"], "complete")
        self.assertGreater(len(result["tools"]), 0)
        shape = next(tool for tool in result["tools"] if tool["name"] == "get_shape")
        self.assertEqual(shape["_meta"]["com.daedalmap/access"]["pricing"], "free")
        self.assertEqual(result["ttlMs"], 60_000)
        self.assertEqual(result["_meta"][META_SERVER_INFO]["version"], "1.0.2")
        self.assertGreater(result["ttlMs"], 0)
        self.assertEqual(result["cacheScope"], "public")
        self.assertIn(META_SERVER_INFO, result["_meta"])
        self.assertEqual(response.headers["MCP-Protocol-Version"], MODERN)

    def test_modern_tool_call_runs_and_records_client_identity(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event") as log_mock:
            response = self._modern(
                "tools/call", {"name": "get_tool_help", "arguments": {"topic": "overview"}},
                name="get_tool_help",
            )
        self.assertEqual(response.status_code, 200, response.text)
        result = response.json()["result"]
        self.assertEqual(result["resultType"], "complete")
        self.assertNotIn("ttlMs", result)
        self.assertIn(META_SERVER_INFO, result["_meta"])
        self.assertEqual(self.captured["mcp_protocol_version"], MODERN)
        self.assertEqual(self.captured["mcp_client_name"], "claude-ai")
        self.assertEqual(log_mock.call_args.kwargs["metadata"]["mcp_client_name"], "claude-ai")

    def test_free_shape_batch_skips_denied_material_and_preserves_item_order(self) -> None:
        """A free facade must never give a restricted ID to the shape reader."""
        fetched_ids: list[list[str]] = []

        def selection(_payload, *, scope_limit=None):
            self.assertIsNotNone(scope_limit)
            return ["USA-ALLOW", "USA-DENY", "USA-MISSING"], None

        def access_rows(loc_ids, **_kwargs):
            self.assertEqual(loc_ids, ["USA-ALLOW", "USA-DENY", "USA-MISSING"])
            return [
                {"loc_id": "USA-ALLOW", "bank_id": "allowed"},
                {"loc_id": "USA-DENY", "bank_id": "restricted"},
            ]

        def references(loc_ids, **_kwargs):
            fetched_ids.append(list(loc_ids))
            return {"results": [{
                "loc_id": "USA-ALLOW", "ok": True, "has_shape": True,
            }]}

        def access(_request, *, bank_ids, include_polygon):
            self.assertFalse(include_polygon)
            return {
                "allow": bank_ids == {"allowed"},
                "settlement_required": bank_ids != {"allowed"},
            }

        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_geometry_selection", selection),
            mock.patch("mapmover.runtime.detail_temporal_mcp.access_rows", access_rows),
            mock.patch("mapmover.runtime.detail_temporal_mcp.references", references),
            mock.patch("mapmover.runtime.geometry_catalog.geometry_bank_id_map_for_metadata", return_value={
                "USA-ALLOW": "allowed", "USA-DENY": "restricted",
            }),
            mock.patch("mapmover.runtime.geometry_catalog.geometry_bank_citations", return_value=[]),
            mock.patch("mapmover.routes.mcp._geometry_material_effective_access", side_effect=access),
            mock.patch("mapmover.routes.mcp._authorize_material_tool", new=mock.AsyncMock(return_value=(None, None))),
            mock.patch("mapmover.routes.mcp._log_mcp_tool_usage_event"),
        ):
            response = self._modern(
                "tools/call",
                {"name": "get_shape", "arguments": {"loc_ids": ["USA-ALLOW", "USA-DENY", "USA-MISSING"]}},
                name="get_shape",
            )

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(fetched_ids, [["USA-ALLOW"]])
        payload = response.json()["result"]["structuredContent"]
        self.assertTrue(payload["ok"])
        self.assertEqual([item["loc_id"] for item in payload["items"]], ["USA-ALLOW", "USA-DENY", "USA-MISSING"])
        self.assertTrue(payload["items"][0]["ok"])
        self.assertEqual(payload["items"][1]["error"]["code"], "free_material_required")
        self.assertEqual(payload["items"][2]["error"]["code"], "not_found")

    def test_temporal_country_size_and_commune_boundary_guidance(self):
        for loc, code, hint in [("CAN", "geometry_too_large_for_inline", "include_polygon=false"),
                                ("FRA-PLACE-75056", "place_boundary_required", "admin.native_id"),
                                ("MARINE-XOA", "free_shape_unavailable", "free shape source")]:
            with (
                mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_geometry_selection",
                           return_value=([loc], None)),
                mock.patch("mapmover.runtime.detail_temporal_mcp.access_rows",
                           return_value=[{"loc_id": loc, "bank_id": None}]),
                mock.patch("mapmover.runtime.detail_temporal_mcp.declaration", return_value={"level": 0} if loc == "CAN" else None),
                mock.patch("mapmover.runtime.detail_temporal_mcp.references") as reader,
                mock.patch("mapmover.runtime.geometry_catalog.geometry_bank_id_map_for_metadata", return_value={}),
                mock.patch("mapmover.runtime.geometry_catalog.geometry_bank_citations", return_value=[]),
                mock.patch("mapmover.routes.mcp._log_mcp_tool_usage_event"),
            ):
                response = self._modern("tools/call", {"name": "get_shape", "arguments": {
                    "loc_id": loc, "include_polygon": True}}, name="get_shape")
            reader.assert_not_called()
            payload = response.json()["result"]["structuredContent"]
            self.assertEqual(payload["error"]["code"], code)
            self.assertIn(hint, payload["guidance"]["message"])

    def test_shape_provenance_failure_is_not_a_missing_place(self):
        with (
            mock.patch("mapmover.runtime.geometry_tool_jobs.resolve_geometry_selection",
                       return_value=(["CAN-BC"], None)),
            mock.patch("mapmover.runtime.detail_temporal_mcp.access_rows",
                       return_value=[{"loc_id": "CAN-BC", "bank_id": None}]),
            mock.patch("mapmover.runtime.detail_temporal_mcp.references") as reader,
            mock.patch("mapmover.runtime.geometry_catalog.geometry_bank_id_map_for_metadata", return_value={}),
            mock.patch("mapmover.runtime.geometry_catalog.geometry_bank_citations", return_value=[]),
            mock.patch("mapmover.routes.mcp._log_mcp_tool_usage_event"),
        ):
            response = self._modern("tools/call", {"name": "get_shape", "arguments": {"loc_id": "CAN-BC"}},
                                    name="get_shape")
        reader.assert_not_called()
        payload = response.json()["result"]["structuredContent"]
        self.assertEqual(payload["error"]["code"], "shape_provenance_unavailable")
        self.assertEqual(payload["guidance"]["action"], "report_failure")

    def test_base64_encoded_mcp_name_is_decoded_before_comparison(self) -> None:
        encoded = "=?base64?" + base64.b64encode(b"get_tool_help").decode() + "?="
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            response = self._modern(
                "tools/call", {"name": "get_tool_help", "arguments": {"topic": "overview"}}, name=encoded,
            )
        self.assertEqual(response.status_code, 200, response.text)

    def test_installed_conversion_limits_do_not_leak_to_hosted_tools(self):
        from mapmover.routes import mcp
        from mapmover.resource_policy import request_resources
        from mapmover.runtime.reference_exchange import _conversion_limit

        def schema():
            tool = next(t for t in mcp._request_tools("geography") if t["name"] == "convert_reference")
            return tool["inputSchema"]["properties"]

        original = json.dumps(schema(), sort_keys=True)
        args = {"iso3": "USA", "from_system": "zip", "value": "80202", "limit": 201}
        batch = {"iso3": "USA", "items": [dict(args, limit=100)] * 251}
        for local in (False, True, False):
            with request_resources(local=local):
                if local:
                    self.assertNotIn("maximum", schema()["limit"])
                    self.assertNotIn("maxItems", schema()["items"])
                    self.assertIsNone(mcp._convert_reference_scope_error(args))
                    self.assertIsNone(mcp._convert_reference_scope_error(batch))
                    for bad in [0, -1, True, 1.5]:
                        self.assertIsNotNone(mcp._convert_reference_scope_error(dict(args, limit=bad)))
                else:
                    self.assertEqual(json.dumps(schema(), sort_keys=True), original)
                    self.assertIsNotNone(mcp._convert_reference_scope_error(dict(args, local_files=True)))
                    self.assertEqual(mcp._convert_reference_scope_error(batch)["code"], "conversion_plan_too_large")
                self.assertEqual(mcp._run_conversion(local, _conversion_limit, 201), 201 if local else 100)
                self.assertEqual(mcp._normalize_crosswalk_limit(201), 201 if local else 100)
                self.assertIsNotNone(mcp._convert_reference_scope_error(dict(args, iso3="GLOBAL")))
        self.assertEqual(_conversion_limit(201), 100)

    def test_conversion_preserves_supported_targets_on_error(self) -> None:
        with mock.patch("mapmover.runtime.reference_exchange.convert_reference", return_value={
            "ok": False, "results": [],
            "error": {"code": "unsupported_target_system", "message": "Choose a supported target.",
                      "available_target_systems": ["admin_2", "overlay_zcta"]},
        }):
            response = self._modern("tools/call", {"name": "convert_reference", "arguments": {
                "iso3": "USA", "from_system": "zip", "value": "80202", "to_system": "metro_area",
            }}, name="convert_reference")
        self.assertEqual(response.status_code, 200, response.text)
        error = response.json()["result"]["structuredContent"]["error"]
        self.assertEqual(error["available_target_systems"], ["admin_2", "overlay_zcta"])

    def test_geography_reports_only_selected_canadian_point_routes(self) -> None:
        discovery = {
            "ok": True, "catalog": "geometry", "scope_id": "CAN", "coverage": [
                {"scope_id": "CAN", "family_id": "administrative"},
                {"scope_id": "CAN", "family_id": "health_region"},
                {"scope_id": "CAN", "family_id": "postal_area"},
            ],
        }
        with (
            mock.patch("mapmover.runtime.reference_exchange.geography_detail", return_value=discovery),
            mock.patch("mapmover.runtime.selected_family_query.selected_family_paths", side_effect=lambda scope, family: (
                ("bounds", "shapes") if (scope, family) == ("CAN", "postal_area") else None
            )),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            response = self._modern(
                "tools/call", {"name": "get_geography", "arguments": {"scope_id": "CAN"}},
                name="get_geography",
            )
        self.assertEqual(response.status_code, 200, response.text)
        coverage = response.json()["result"]["structuredContent"]["coverage"]
        availability = {row["family_id"]: row["point_route_available"] for row in coverage}
        self.assertEqual(availability, {
            "administrative": True,
            "health_region": False,
            "postal_area": True,
        })

    def test_geography_scope_defaults_to_compact_and_accepts_a_focused_family(self) -> None:
        source = {"edition_year": 2025, "authority": "Publisher", "source_notes": "x" * 50000}
        discovery = {"ok": True, "catalog": "geometry", "scope_id": "CAN", "coverage": [
            {"scope_id": "CAN", "family_id": "electoral_district", "source_editions": [source],
             "edition_years": [2025], "year_selection": {"selected_edition_year": 2025, "editions": [source]}},
        ]}
        with (mock.patch("mapmover.runtime.reference_exchange.geography_detail", return_value=discovery) as details,
              mock.patch("mapmover.runtime.selected_family_query.selected_family_paths", return_value=None),
              mock.patch("mapmover.runtime.selected_family_query.selected_family_point_route", return_value=None),
              mock.patch("mapmover.runtime.geography_source_credits.geography_source_license_summaries", return_value=[])):
            response = self._modern("tools/call", {"name": "get_geography", "arguments": {"scope_id": "CAN"}},
                                    name="get_geography")
            self.assertLess(len(response.content), 5000)
            row = response.json()["result"]["structuredContent"]["coverage"][0]
            self.assertEqual(row["source_authorities"], ["Publisher"])
            self.assertEqual(row["edition_years"], [2025])
            response = self._modern("tools/call", {"name": "get_geography", "arguments": {
                "scope_id": "CAN", "family_id": "electoral_district", "detail": "full",
            }}, name="get_geography")
            details.assert_called_with(scope_id="CAN", family_id="electoral_district", year=None)
            self.assertEqual(response.json()["result"]["structuredContent"]["coverage"][0]["source_editions"], [source])

    def test_split_guides_keep_every_example_on_the_selected_connector(self):
        from jsonschema import Draft202012Validator
        from contracts.mcp_catalog_directory import validate_filters
        from mapmover.mcp_facade_catalog import _facade_tools

        for scope in ("research", "free/research", "geometry", "free/geography"):
            path = "/mcp/" + scope
            tools = {tool["name"]: tool for tool in _facade_tools(scope)}
            schemas = {name: tool["inputSchema"] for name, tool in tools.items()}

            def help_for(**args):
                response = self._modern("tools/call", {"name": "get_tool_help", "arguments": args},
                                        path=path, name="get_tool_help").json()
                self.assertNotIn("error", response)
                self.assertFalse(response["result"].get("isError"))
                return response["result"]["structuredContent"]

            topics = schemas["get_tool_help"]["properties"]["topic"]["enum"]
            for topic in topics:
                guide = help_for(topic=topic)
                steps = guide.get("workflow", {}).get("steps", [])
                steps += [entry["next_call"] for entry in guide.get("workflows", [])]
                self.assertTrue(steps, (scope, topic))
                for step in steps:
                    self.assertNotIn("mcp_endpoint", step)
                    Draft202012Validator(schemas[step["tool"]]).validate(step["arguments"])
                    if step["tool"] == "get_catalog":
                        validate_filters(step["arguments"])
            for question in ("What do you know about Aurora, Colorado?", "Springfield", "GERS in Brazil"):
                guide = help_for(question=question)
                if guide["help_topic"] == "overview":
                    self.assertIsNone(guide["next_step"])
            if scope.endswith("research"):
                self.assertNotIn("get_geography", json.dumps(tools))
                self.assertNotIn("catalog='geometry'", json.dumps(tools))
                self.assertIn("place", topics)
                self.assertEqual(help_for(question="Overture")["help_topic"], "overview")
                study = help_for(topic="study")["workflow"]["steps"]
                pair = study[-2]["arguments"]["sources"][0]
                query = study[-1]["arguments"]
                self.assertEqual(query["allowed_source_ids"], [pair["source_id"]])
                self.assertEqual({k: query[k] for k in pair}, pair)
                self.assertGreater(len(help_for(topic="comparison")["workflow"]["steps"][-1]
                                       ["arguments"]["filters"]["region_ids"]), 1)
                continue

            self.assertEqual(set(schemas["get_catalog"]["properties"]), {"catalog"})
            self.assertTrue(any(x["next_call"]["arguments"].get("topic") == "custom_data"
                                for x in help_for()["workflows"]))
            steps = help_for(topic="custom_data")["workflow"]["steps"]
            sample, check, batch, shape = [step["arguments"] for step in steps]
            codes = sample["columns"][0]["values"]
            self.assertEqual(codes, check["identifiers"])
            self.assertEqual([item["value"] for item in batch["items"]], codes)
            self.assertEqual([item["row_index"] for item in batch["items"]], list(range(len(codes))))
            self.assertTrue(codes[0].startswith("0"))
            self.assertTrue(shape["include_polygon"])
            self.assertEqual(shape["loc_id"], "USA-CA-075")
            self.assertTrue(any(e["include_polygon"] for e in schemas["get_shape"]["examples"]))
            box = schemas["resolve_deep_bbox"]["examples"][0]
            self.assertEqual(sample["columns"][0]["name"], "county_fips")
            from mapmover.runtime.dataset_column_selection import identify_dataset_geography
            for header in ("county_code", "county_fips"):
                result = identify_dataset_geography([{"name": header, "values": codes}], country_scope="USA")
                self.assertEqual(result["candidates"][0]["header"], header)
            shallow = schemas["resolve_bbox"]["examples"][0]
            self.assertEqual(shallow["scope_id"], "CAN")
            self.assertEqual(box["shallow_loc_id"], "CAN-BC")
            self.assertEqual(shallow["corners"], box["corners"])
            self.assertTrue(all(49.28 < p["lat"] < 49.29 and -123.13 < p["lon"] < -123.11
                                for p in box["corners"]))

    def test_empty_help_lists_executable_tasks_for_each_facade(self) -> None:
        from jsonschema import Draft202012Validator

        for scope in ("free", "data", "bridges", "geography", "research", "free/research", "geometry", "free/geography"):
            with self.subTest(scope=scope):
                path = f"/mcp/{scope}"
                tools = {item["name"]: item["inputSchema"]
                         for item in self._modern("tools/list", path=path).json()["result"]["tools"]}
                self.assertTrue(Draft202012Validator(tools["get_tool_help"]).is_valid({}))
                response = self._modern("tools/call", {"name": "get_tool_help", "arguments": {}},
                                        path=path, name="get_tool_help")
                payload = response.json()["result"]["structuredContent"]
                self.assertEqual(payload["help_topic"], "overview")
                self.assertIn(payload["next_step"]["tool"], tools)
                signatures = []
                for workflow in payload["workflows"]:
                    call = workflow["next_call"]
                    self.assertNotIn("mcp_endpoint", call)
                    Draft202012Validator(tools[call["tool"]]).validate(call["arguments"])
                    signatures.append((call["tool"], json.dumps(call["arguments"], sort_keys=True)))
                self.assertEqual(len(signatures), len(set(signatures)))

    def test_remote_data_and_identity_help_stay_on_the_current_facade(self) -> None:
        for scope, topic, expected_call in (
            ("data", "remote_data", ("get_catalog", {"catalog": "data", "delivery": "remote"})),
            ("bridges", "bridges", ("list_bridges", {"type": "identity"})),
        ):
            with self.subTest(topic=topic):
                response = self._modern("tools/call", {"name": "get_tool_help", "arguments": {"topic": topic}},
                                        path=f"/mcp/{scope}", name="get_tool_help")
                payload = response.json()["result"]["structuredContent"]
                call = payload["next_step"]
                self.assertEqual((call["tool"], call["arguments"]), expected_call)
                self.assertTrue(all("mcp_endpoint" not in step for step in payload["workflow"]["steps"]))
                executed = self._modern("tools/call", {"name": call["tool"], "arguments": call["arguments"]},
                                        path=f"/mcp/{scope}", name=call["tool"])
                result = executed.json()
                self.assertIn("result", result, result)
                self.assertFalse(result["result"].get("isError"), result)

    def test_free_point_help_lists_the_bounded_deep_point_tool(self) -> None:
        response = self._modern("tools/call", {"name": "get_tool_help", "arguments": {
            "tool_name": "resolve_point",
        }}, name="get_tool_help")
        self.assertEqual(response.status_code, 200, response.text)
        help_payload = response.json()["result"]["structuredContent"]
        self.assertIn("resolve_deep_point", help_payload["recommended_next_calls"])
        path = "/mcp/free?registry=claude"
        listed = self._modern("tools/list", path=path).json()["result"]["tools"]
        legacy = self.client.post(path, headers={"MCP-Protocol-Version": "2025-06-18"}, json={
            "jsonrpc": "2.0", "id": "legacy-list", "method": "tools/list", "params": {},
        }).json()["result"]["tools"]
        self.assertEqual([tool["name"] for tool in listed], [tool["name"] for tool in legacy])
        self.assertEqual(len([tool for tool in listed if tool["name"] == "resolve_deep_point"]), 1)
        deep = next(tool for tool in listed if tool["name"] == "resolve_deep_point")
        limit = deep["inputSchema"]["properties"]["points"]["maxItems"]
        self.assertEqual(deep["_meta"]["com.daedalmap/access"]["limits"]["free"], limit)
        response = self._modern("tools/call", {"name": "get_tool_help", "arguments": {
            "tool_name": "resolve_deep_point",
        }}, path=path, name="get_tool_help")
        help_payload = response.json()["result"]["structuredContent"]
        self.assertEqual(help_payload["tool_name"], "resolve_deep_point")
        self.assertEqual(help_payload["input_schema"], deep["inputSchema"])
        self.assertEqual(help_payload["available_on_facades"], ["/mcp/free"])
        self.assertIn("Admin 1 deep_scope_loc_id", help_payload["input_schema"]["properties"]["shallow_loc_id"]["description"])
        rejected = self._modern("tools/call", {"name": "resolve_deep_point", "arguments": {
            "shallow_loc_id": "CAN-NS", "points": [{"lat": 44.65, "lon": -63.58}] * (limit + 1),
        }}, name="resolve_deep_point")
        self.assertEqual(rejected.json()["result"]["structuredContent"]["error"]["code"],
                         "free_facade_limit_exceeded")

    def test_free_facade_honors_launch_free_for_public_metered_packs(self) -> None:
        api_pack = {"pack_id": "world_factbook", "pack_version": "1",
                    "product_policy": {"pricing": "paid", "query_profile": "standard_data"},
                    "material_policy": {"permission": "paid", "hosted_access": {"publication_ready": True}}}
        params = {"name": "get_data", "arguments": {
            "pack_id": "world_factbook", "metrics": ["population"], "filters": {"region_ids": ["CAN"]},
        }}
        with (
            mock.patch("mapmover.data_loading.load_catalog", return_value={}),
            mock.patch("mapmover.data_loading.get_pack_metadata", return_value=api_pack),
            mock.patch("mapmover.data_loading.load_api_catalog", return_value={"packs": [api_pack]}),
            mock.patch("mapmover.routes.mcp.execute_query_dataset_payload",
                       return_value=JSONResponse({"rows": [{"population": 1}], "row_count": 1})) as execute,
        ):
            for mode, error_code in [("enforce", "free_pack_required"), ("launch_free", None)]:
                with mock.patch.dict("os.environ", {"DAEDALMAP_ACCESS_POLICY_JSON": json.dumps({"mode": mode})}):
                    result = self._modern("tools/call", params, name="get_data").json()["result"]
                if error_code:
                    self.assertEqual(result["structuredContent"]["error"]["code"], error_code)
                else:
                    self.assertEqual(result["structuredContent"]["rows"], [{"population": 1}])
            api_pack["material_policy"]["hosted_access"]["publication_ready"] = False
            with mock.patch.dict("os.environ", {"DAEDALMAP_ACCESS_POLICY_JSON": '{"mode": "launch_free"}'}):
                result = self._modern("tools/call", params, name="get_data").json()["result"]
            self.assertEqual(result["structuredContent"]["error"]["code"], "free_material_required")
            execute.assert_awaited_once()

    def test_geography_domain_provenance_displays_reviewed_publishers(self) -> None:
        discovery = {"ok": True, "scope_id": "GLOBAL",
                     "coverage": [{"scope_id": "GLOBAL", "source_system": "source_registry_key"}]}
        summary = {"scope_id": "GLOBAL", "source_systems": ["Reviewed publisher"],
                   "release_id": "global_selected"}
        with (
            mock.patch("mapmover.runtime.reference_exchange.geography_detail", return_value=discovery),
            mock.patch("mapmover.runtime.geography_source_credits.geography_source_license_summaries",
                       return_value=[summary]),
            mock.patch("mapmover.routes.mcp.log_api_query_event"),
        ):
            response = self._modern("tools/call", {"name": "get_geography", "arguments": {"scope_id": "GLOBAL"}},
                                    name="get_geography")
        self.assertEqual(response.status_code, 200, response.text)
        result = response.json()["result"]["structuredContent"]
        self.assertEqual(result["provenance"]["source_systems"], ["Reviewed publisher"])
        self.assertEqual(result["coverage"][0]["source_system"], "source_registry_key")

    def test_geography_and_point_help_agree_on_selected_marine_routes(self) -> None:
        from mapmover.routes.mcp import _annotate_geography_point_routes, _marine_point_routes

        coverage = {"coverage": [{"scope_id": "MARINE", "family_id": family}
                                 for family in ("maritime_zone", "water_body", "named_feature")]}
        catalog = {"domain_profiles": [{"release_unit_id": "MARINE", "active_release": {
            "publication_status": "published", "runtime_artifacts": {"bbox_index": "bounds",
                "reference_graph": "graph", "family_shape_banks": {"water_body": {}, "maritime_zone": {}}},
        }}]}
        with mock.patch("mapmover.routes.mcp.load_geometry_catalog", return_value=catalog):
            self.assertEqual(_marine_point_routes(), ({"maritime_zone", "water_body"}, True))
            _annotate_geography_point_routes(coverage)
        self.assertEqual([row["point_route_available"] for row in coverage["coverage"]], [True, True, False])

    def test_free_shape_matches_selected_file_and_indexed_level_before_policy(self) -> None:
        from pathlib import Path
        import pandas as pd
        from mapmover.runtime import admin_spine_query as query, geometry_catalog as catalog

        path = "geometry/units/AAA/releases/current/selected/serving_layout/admin_0_3.parquet"
        bank = {"bank_id": "selected", "scope": "AAA", "family_id": "administrative",
                "bank_role": "selected_admin_spine", "geometry_path": path,
                "material_policy": {"hosted_access": {"free_allowed": True},
                                    "surface_access": {"hosted_results": True, "client_geometry": False}}}
        edition = {"scope_id": "AAA", "family_id": "administrative", "bank_id": "selected"}
        doc = {"geometry_banks": [bank], "family_edition_index": [
            dict(edition, admin_level=level) for level in (0, 1)]}
        root = Path("data")
        frame = pd.DataFrame([{"loc_id": "AAA-01", "admin_level": 1, "iso_a3": "AAA",
                               "geometry_bank": "old/admin_0_3.parquet"}])
        with (mock.patch.object(query, "DATA_ROOT", root),
              mock.patch.object(query, "layout_root", return_value=(root / path).parent),
              mock.patch.object(query, "layout_available", return_value=True),
              mock.patch.object(query, "_layout_manifest", return_value={}),
              mock.patch.object(query, "lease_query_connection"),
              mock.patch.object(query, "is_cloud_mode", return_value=True),
              mock.patch.object(query.point_queries, "read_spine_rows", return_value=frame)):
            rows = query.load_rows_by_loc_ids("AAA", ["AAA-01"], columns=list(frame)).to_dict("records")
        with mock.patch.object(catalog, "load_geometry_catalog", return_value=doc):
            resolve = catalog.geometry_bank_id_map_for_metadata
            self.assertEqual(resolve(rows), {"AAA-01": "selected"})
            for changes in ({"admin_level": 2}, {"iso_a3": "BBB"}, {"geometry_bank": "old/admin_0_3.parquet"}):
                self.assertEqual(resolve([{**rows[0], **changes}]), {})
            for surface, allowed in (("hosted_results", True), ("client_geometry", False)):
                self.assertEqual(catalog.geometry_bank_access_facts(
                    bank_ids={"selected"}, free_only=True, surface=surface)[1], allowed)
            doc["geometry_banks"].append(dict(bank, bank_id="other"))
            doc["family_edition_index"].append(dict(edition, admin_level=1, bank_id="other"))
            self.assertEqual(resolve(rows), {})

    def test_free_shape_discovery_distinguishes_metadata_from_polygon_access(self) -> None:
        from mapmover.runtime.geometry_catalog import free_shape_access_summary

        banks = [{"material_policy": {"hosted_access": {"free_allowed": True},
                    "surface_access": {"hosted_results": True, "client_geometry": False}}},
                 {"material_policy": {"hosted_access": {"free_allowed": False},
                    "surface_access": {"hosted_results": True, "client_geometry": True}}}]
        self.assertEqual(free_shape_access_summary(banks), {
            "bank_count": 2, "basis": "selected_geometry_bank_policy", "metadata": "some", "polygon": "none",
        })
        self.assertEqual(free_shape_access_summary([{}]), {
            "bank_count": 1, "basis": "selected_geometry_bank_policy", "metadata": "none", "polygon": "none",
            "policy_status": "missing",
        })

    def test_conversion_labels_ranked_rows_using_one_exact_identity_read(self) -> None:
        from mapmover.routes.mcp import _add_conversion_result_names

        rows = [
            {"value": "USA-ZCTA-80202", "direction": "incoming", "name": None},
            {"value": "USA-CO-031", "direction": "outgoing", "name": "Existing county label"},
            {"value": "USA-ZCTA-80202", "direction": "outgoing"},
            {"value": "00202", "system": "overlay_zcta"},
        ]
        with mock.patch("mapmover.runtime.reference_graph.identities", return_value=[
            {"loc_id": "USA-ZCTA-80202", "name": "ZCTA 80202"},
        ]) as read:
            _add_conversion_result_names([{"results": rows[:2]}, {"results": rows[2:]}])
        read.assert_called_once_with(["USA-ZCTA-80202"], require_route=True)
        self.assertEqual([row.get("name") for row in rows],
                         ["ZCTA 80202", "Existing county label", "ZCTA 80202", None])

    # --- modern validation errors -------------------------------------------

    def _assert_error(self, response, status: int, code: int) -> dict:
        self.assertEqual(response.status_code, status, response.text)
        error = response.json()["error"]
        self.assertEqual(error["code"], code)
        return error

    def test_unsupported_version_lists_supported_versions(self) -> None:
        response = self._modern(
            "tools/list", {"_meta": _modern_meta("2099-01-01")},
            headers=_modern_headers("tools/list", version="2099-01-01"),
        )
        error = self._assert_error(response, 400, -32022)
        self.assertEqual(error["data"]["requested"], "2099-01-01")
        self.assertEqual(error["data"]["supported"], ADVERTISED_PROTOCOL_VERSIONS)

    def test_header_and_meta_version_mismatch_is_rejected(self) -> None:
        response = self._modern(
            "tools/list", {"_meta": _modern_meta(MODERN)},
            headers=_modern_headers("tools/list", version="2025-06-18"),
        )
        self._assert_error(response, 400, -32020)

    def test_missing_or_wrong_mcp_method_header_is_rejected(self) -> None:
        self._assert_error(self._modern("tools/list", headers={"MCP-Protocol-Version": MODERN}), 400, -32020)
        self._assert_error(self._modern("tools/list", headers=_modern_headers("prompts/list")), 400, -32020)

    def test_missing_or_wrong_mcp_name_header_is_rejected(self) -> None:
        call = {"name": "get_tool_help", "arguments": {"topic": "overview"}}
        self._assert_error(self._modern("tools/call", call), 400, -32020)
        self._assert_error(self._modern("tools/call", call, name="get_catalog"), 400, -32020)

    def test_missing_client_capabilities_is_invalid_params(self) -> None:
        response = self._modern("tools/list", {"_meta": _modern_meta(capabilities=False)})
        self._assert_error(response, 400, -32602)

    def test_meta_version_without_header_is_rejected(self) -> None:
        response = self._modern("tools/list", headers={"Mcp-Method": "tools/list"})
        self._assert_error(response, 400, -32020)

    def test_removed_and_unknown_methods_are_http_404(self) -> None:
        self._assert_error(self._modern("ping"), 404, -32601)
        self._assert_error(self._modern("no/such_method"), 404, -32601)

    def test_unknown_tool_stays_a_200_tool_lookup_error(self) -> None:
        with mock.patch("mapmover.routes.mcp.log_api_query_event"):
            response = self._modern("tools/call", {"name": "get_fire_data", "arguments": {}}, name="get_fire_data")
        self._assert_error(response, 200, -32601)

    def test_modern_notification_is_accepted_without_body(self) -> None:
        response = self._modern("notifications/initialized", rpc_id=None)
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.content, b"")

    # --- legacy era is unchanged ---------------------------------------------

    def test_legacy_initialize_negotiates_and_issues_session(self) -> None:
        for requested, expected in (("2025-11-25", "2025-11-25"), ("2025-06-18", "2025-06-18"), ("1999-01-01", "2025-06-18")):
            response = self.client.post("/mcp/free", json={
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {"protocolVersion": requested, "capabilities": {}, "clientInfo": {"name": "Claude AI"}},
            })
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["result"]["protocolVersion"], expected)
            self.assertNotIn("resultType", response.json()["result"])
            self.assertTrue(response.headers.get("Mcp-Session-Id", "").startswith("dm1.claude-ai."))
            self.assertEqual(self.captured["mcp_protocol_version"], expected)

    def test_legacy_requests_carry_no_modern_fields(self) -> None:
        response = self.client.post(
            "/mcp/free", headers={"MCP-Protocol-Version": "2025-06-18"},
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
        )
        self.assertEqual(response.status_code, 200)
        result = response.json()["result"]
        self.assertNotIn("resultType", result)
        self.assertNotIn("ttlMs", result)
        self.assertEqual(response.headers["MCP-Protocol-Version"], "2025-06-18")
        ping = self.client.post("/mcp/free", json={"jsonrpc": "2.0", "id": 3, "method": "ping"})
        self.assertEqual(ping.json()["result"], {})

    def test_legacy_server_discover_without_modern_metadata_is_method_not_found(self) -> None:
        response = self.client.post(
            "/mcp/free", headers={"MCP-Protocol-Version": "2025-06-18"},
            json={"jsonrpc": "2.0", "id": 4, "method": "server/discover", "params": {}},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["error"]["code"], -32601)

    # --- rollback switch -------------------------------------------------------

    def test_disabled_modern_protocol_restores_legacy_fallback_trigger(self) -> None:
        with mock.patch.dict("os.environ", {"MCP_MODERN_PROTOCOL_ENABLED": "0"}):
            response = self._modern("server/discover")
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json()["error"]["code"], -32000)


if __name__ == "__main__":
    unittest.main()
