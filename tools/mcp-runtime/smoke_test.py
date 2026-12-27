"""Offline post-install smoke test for the extracted MCP runtime bundle."""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

PROTOCOL_VERSION = "2025-06-18"
BUNDLE_ROOT = Path(__file__).resolve().parent
if str(BUNDLE_ROOT) not in sys.path:
    sys.path.insert(0, str(BUNDLE_ROOT))

from server import create_app, packaged_services  # noqa: E402


def _post(client: TestClient, endpoint: str, method: str, params: dict | None = None) -> dict:
    response = client.post(
        endpoint,
        headers={
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": PROTOCOL_VERSION,
        },
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
    )
    if response.status_code != 200:
        raise RuntimeError(f"{endpoint} {method} returned {response.status_code}: {response.text}")
    payload = response.json()
    rendered = json.dumps(payload)
    if "ModuleNotFoundError" in rendered or "ImportError" in rendered:
        raise RuntimeError(f"{endpoint} {method} hit an incomplete bundle: {rendered}")
    return payload


def _call(client: TestClient, service: str, name: str, arguments: dict) -> dict:
    return _post(
        client,
        f"/mcp/{service}",
        "tools/call",
        {"name": name, "arguments": arguments},
    )


def _fixture(root: Path) -> None:
    geometry = root / "geometry"
    geometry.mkdir(parents=True)
    (root / "catalog.json").write_text('{"sources": []}\n', encoding="utf-8")
    (geometry / "geometry_catalog.json").write_text(
        '{"countries": [], "country_profiles": [], "geometry_products": []}\n',
        encoding="utf-8",
    )


def _downloaded_fixture(root: Path) -> None:
    package = root / "example-lite"
    package.mkdir(parents=True)
    (package / "geometry.json").write_text(json.dumps({
        "profile": "downloadable_geometry_package", "package_tier": "lite",
        "package_id": "example-lite", "country_code": "TST", "version": "1.0.0",
        "components": ["reference"], "files": [],
    }), encoding="utf-8")


def main() -> int:
    corners = [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
               {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]
    added_geometry_calls = {
        "resolve_bbox": {"corners": corners},
        "resolve_deep_bbox": {"corners": corners, "shallow_loc_id": "TST-1"},
        "list_bridges": {},
        "get_bridge": {"system": "overture_gers"},
        "query_bridge": {"system": "overture_gers", "country_scope": "TST", "external_id": "example"},
    }
    geometry_calls = {**added_geometry_calls,
        "get_tool_help": {"tool_name": "resolve_point"},
        "get_catalog": {},
        "get_pack": {"pack_id": "geography"},
        "resolve_point": {"lat": 0.0, "lon": 0.0},
        "resolve_deep_point": {"lat": 0.0, "lon": 0.0, "admin_1_loc_id": "USA-CA"},
        "get_loc_id_info": {"loc_id": "USA"},
        "identify_dataset_geography": {
            "columns": [{"name": "postal_code", "values": ["00601"]}],
        },
        "identify_reference_system": {"identifier": "00601"},
        "convert_reference": {"from_system": "zip", "value": "00601", "to_system": "loc_id"},
        "compare_geographies": {"left_loc_id": "USA", "right_loc_id": "CAN"},
        "get_geography": {"family_id": "admin"},
        "get_shape": {"loc_id": "USA", "include_polygon": False},
    }
    research_calls = {
        "get_tool_help": {"tool_name": "query_research_source_data"},
        "how_research_mcp_works": {},
        "where_is_research_data": {},
        "get_catalog": {"catalog": "data"},
        "resolve_research_geography": {"locations": ["United States"]},
        "compare_tracts": {"loc_id": "USA-CO-013", "from_year": 2000, "to_year": 2020},
        "search_research_sources": {"query": "earthquakes"},
        "resolve_research_corpus_intent": {"query": "earthquakes"},
        "get_research_pack": {"pack_id": "earthquakes"},
        "ask_research_sources": {"source_ids": ["missing"], "question": "test"},
        "prepare_research_corpus": {"sources": [{"pack_id": "missing", "source_id": "missing"}]},
        "get_data": {"pack_id": "missing", "source_id": "missing", "metrics": ["value"]},
        "query_research_source_data": {
            "source_ids": ["missing"],
            "query": {"source_id": "missing", "metrics": []},
        },
    }

    with tempfile.TemporaryDirectory(prefix="daedalmap-mcp-smoke-") as temp_name:
        data_root = Path(temp_name) / "data"
        _fixture(data_root)
        available = packaged_services()
        modes = {}
        dispatched_calls = {service: 0 for service in available}
        modes_to_test = [service for service in ("geometry", "research") if service in available]
        if len(modes_to_test) == 2:
            modes_to_test.append("geometry,research")
        for services in modes_to_test:
            client = TestClient(create_app(data_root, services=services))
            if client.get("/health").status_code != 200:
                raise RuntimeError(f"Health check failed for services={services}")
            mode = {}
            for service in services.split(","):
                endpoint = f"/mcp/{service}"
                _post(client, endpoint, "initialize", {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "bundle-smoke", "version": "1.0"},
                })
                listed = _post(client, endpoint, "tools/list")["result"]["tools"]
                mode[service] = len(listed)
                if service == "research":
                    resources = _post(client, endpoint, "resources/list")["result"]["resources"]
                    if len(resources) != 3:
                        raise RuntimeError(f"Research resource mismatch: {len(resources)}")
                    for resource in resources:
                        contents = _post(client, endpoint, "resources/read", {"uri": resource["uri"]})["result"]["contents"]
                        if not contents or not contents[0].get("text"):
                            raise RuntimeError(f"Empty Research resource: {resource['uri']}")
                names = {tool["name"] for tool in listed}
                expected = set(geometry_calls if service == "geometry" else research_calls)
                if names != expected:
                    missing = sorted(expected - names)
                    unexpected = sorted(names - expected)
                    raise RuntimeError(
                        f"{service} tool mismatch: missing={missing}, unexpected={unexpected}"
                    )
                calls = geometry_calls if service == "geometry" else research_calls
                for name, arguments in calls.items():
                    response = _call(client, service, name, arguments)
                    if name == "how_research_mcp_works":
                        guide = response["result"]["structuredContent"]["available_tools"]
                        if {entry["name"] for entry in guide} != names:
                            raise RuntimeError("Research startup guide does not match tools/list")
                    if name == "compare_tracts":
                        result = response["result"]
                        error = result["structuredContent"].get("error", {})
                        if not result.get("isError") or error.get("code") != "tract_relationships_unavailable":
                            raise RuntimeError(f"Research tract comparison did not report missing geometry: {result}")
                    dispatched_calls[service] += 1
            modes[services] = mode

        downloaded_calls = 0
        if "geometry" in available:
            downloaded_root = Path(temp_name) / "downloaded"
            _downloaded_fixture(downloaded_root)
            client = TestClient(create_app(downloaded_root, services="geometry"))
            listed = _post(client, "/mcp/geometry", "tools/list")["result"]["tools"]
            downloaded_arguments = {**added_geometry_calls,
                "get_tool_help": {"tool_name": "get_shape"},
                "get_catalog": {"catalog": "geometry"},
                "get_pack": {"pack_id": "example"},
                "get_geography": {"scope_id": "TST"},
                "resolve_point": {"lat": 0.0, "lon": 0.0},
                "resolve_deep_point": {"lat": 0.0, "lon": 0.0, "shallow_loc_id": "TST-1"},
                "get_loc_id_info": {"loc_id": "TST"},
                "identify_dataset_geography": {"columns": [{"name": "latitude", "values": ["0"]},
                                                            {"name": "longitude", "values": ["0"]}]},
                "identify_reference_system": {"identifier": "TST", "country_scope": "TST"},
                "convert_reference": {"iso3": "TST", "from_system": "loc_id", "value": "TST"},
                "compare_geographies": {"left_loc_id": "TST", "right_loc_id": "TST"},
                "get_shape": {"loc_id": "TST"},
            }
            if {tool["name"] for tool in listed} != set(downloaded_arguments):
                raise RuntimeError("Downloaded Geometry tool roster differs from the current contract")
            for name, arguments in downloaded_arguments.items():
                _call(client, "geometry", name, arguments)
                downloaded_calls += 1

    print(json.dumps({
        "status": "PASS",
        "modes": modes,
        "dispatched_calls": dispatched_calls,
        "downloaded_geometry_calls": downloaded_calls,
    }, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
