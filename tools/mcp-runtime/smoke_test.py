"""Offline post-install smoke test for the extracted MCP runtime bundle."""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

PROTOCOL_VERSION = "2025-06-18"
BUNDLE_ROOT = Path(__file__).resolve().parent
if str(BUNDLE_ROOT) not in sys.path:
    sys.path.insert(0, str(BUNDLE_ROOT))

from server import create_app, packaged_services  # noqa: E402
import server  # noqa: E402


def _verify_bundle_manifest() -> int:
    manifest_path = BUNDLE_ROOT / "BUNDLE-MANIFEST.json"
    if not manifest_path.is_file():
        return 0
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files = manifest.get("files")
    if not isinstance(files, list) or manifest.get("file_count") != len(files):
        raise RuntimeError("Bundle manifest has an invalid file count")
    for record in files:
        path = BUNDLE_ROOT / record["path"]
        if not path.is_file():
            raise RuntimeError(f"Bundled file is missing: {record['path']}")
        content = path.read_bytes()
        if len(content) != record["size_bytes"]:
            raise RuntimeError(f"Bundled file has the wrong size: {record['path']}")
        if hashlib.sha256(content).hexdigest() != record["sha256"]:
            raise RuntimeError(f"Bundled file has the wrong digest: {record['path']}")
    return len(files)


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
    verified_files = _verify_bundle_manifest()
    geometry_calls = {
        "get_tool_help": {"tool_name": "resolve_point"},
        "get_catalog": {},
        "get_pack": {"pack_id": "geography"},
        "resolve_point": {"lat": 0.0, "lon": 0.0},
        "resolve_bbox": {"corners": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
                                      {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]},
        "resolve_deep_bbox": {"corners": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
                                           {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}],
                              "shallow_loc_id": "USA-CA"},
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
        "search_research_sources": {"query": "earthquakes"},
        "resolve_research_corpus_intent": {"query": "earthquakes"},
        "get_research_pack": {"pack_id": "earthquakes"},
        "ask_research_sources": {"source_ids": ["missing"], "question": "test"},
        "query_research_source_data": {
            "source_ids": ["missing"],
            "query": {"source_id": "missing", "metrics": []},
        },
    }

    with tempfile.TemporaryDirectory(prefix="daedalmap-mcp-smoke-") as temp_name:
        data_root = Path(temp_name) / "data"
        _fixture(data_root)
        simulated_bundle = Path(temp_name) / "exported-bundle"
        simulated_bundle.mkdir()
        (simulated_bundle / "BUNDLE-MANIFEST.json").write_text(
            json.dumps({"services": ["research"]}), encoding="utf-8",
        )
        with patch.object(server, "BUNDLE_ROOT", simulated_bundle):
            for attempt in (
                lambda: create_app(data_root, cloud_source={"bucket": "ignored", "prefix": "ignored"}),
                lambda: server.main(["--source", "s3://ignored/ignored", "--services", "research"]),
            ):
                try:
                    attempt()
                except ValueError as exc:
                    if "require a local data folder" not in str(exc):
                        raise
                else:
                    raise RuntimeError("Downloaded MCP bundle accepted a cloud source")
        if (BUNDLE_ROOT / "BUNDLE-MANIFEST.json").is_file():
            try:
                create_app(data_root, cloud_source={"bucket": "ignored", "prefix": "ignored"})
            except ValueError as exc:
                if "require a local data folder" not in str(exc):
                    raise
            else:
                raise RuntimeError("Downloaded MCP bundle accepted a cloud source")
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
                    _call(client, service, name, arguments)
                    dispatched_calls[service] += 1
            modes[services] = mode

        downloaded_calls = 0
        if "geometry" in available:
            downloaded_root = Path(temp_name) / "downloaded"
            _downloaded_fixture(downloaded_root)
            client = TestClient(create_app(downloaded_root, services="geometry"))
            listed = _post(client, "/mcp/geometry", "tools/list")["result"]["tools"]
            downloaded_arguments = {
                "get_tool_help": {"tool_name": "get_shape"},
                "get_catalog": {"catalog": "geometry"},
                "get_pack": {"pack_id": "example"},
                "get_geography": {"scope_id": "TST"},
                "resolve_point": {"lat": 0.0, "lon": 0.0},
                "resolve_deep_point": {"lat": 0.0, "lon": 0.0, "shallow_loc_id": "TST-1"},
                "resolve_bbox": {"corners": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
                                              {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}]},
                "resolve_deep_bbox": {"corners": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1},
                                                   {"lat": 1, "lon": 0}, {"lat": 1, "lon": 1}],
                                      "shallow_loc_id": "TST-1"},
                "get_loc_id_info": {"loc_id": "TST"},
                "identify_dataset_geography": {"columns": [{"name": "latitude", "values": ["0"]},
                                                            {"name": "longitude", "values": ["0"]}]},
                "identify_reference_system": {"identifier": "TST", "country_scope": "TST"},
                "convert_reference": {"iso3": "TST", "from_system": "loc_id", "value": "TST"},
                "compare_geographies": {"left_loc_id": "TST", "right_loc_id": "TST"},
                "get_shape": {"loc_id": "TST"},
                "list_bridges": {},
                "get_bridge": {"system": "overture_gers"},
                "query_bridge": {"system": "overture_gers", "country_scope": "TST",
                                 "external_id": "d5654a87-5adf-42b3-9ff7-c656797a1776"},
            }
            if {tool["name"] for tool in listed} != set(downloaded_arguments):
                raise RuntimeError("Downloaded Geometry tool roster differs from the current contract")
            for name, arguments in downloaded_arguments.items():
                _call(client, "geometry", name, arguments)
                downloaded_calls += 1
            bridge_names = {item["name"] for item in _post(client, "/mcp/bridges", "tools/list")["result"]["tools"]}
            if bridge_names != {"get_tool_help", "list_bridges", "get_bridge", "query_bridge"}:
                raise RuntimeError(f"Downloaded Bridge MCP tool roster differs: {sorted(bridge_names)}")
            _post(client, "/mcp/bridges", "tools/call", {"name": "list_bridges", "arguments": {}})

    print(json.dumps({
        "status": "PASS",
        "verified_files": verified_files,
        "modes": modes,
        "dispatched_calls": dispatched_calls,
        "downloaded_geometry_calls": downloaded_calls,
    }, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
