import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import mcp_stdio


def _pack(pack_id, *, release_state="published", surfaces=("api", "mcp"), policy=None):
    return {
        "pack_id": pack_id,
        "pack_name": pack_id,
        "release_state": release_state,
        "catalog_surfaces": list(surfaces),
        "product_policy": policy or {"pricing": "free", "query_profile": "standard_data"},
    }


class MCPStdioCatalogTests(unittest.TestCase):
    def test_only_published_mcp_catalog_products_become_facades_and_prompts(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "catalog.json"
            path.write_text(json.dumps({"packs": [
                _pack("published", policy={
                    "pricing": "free", "query_profile": "event_data",
                    "prompts": [{"name": "sample_prompt", "operation": "count_events"}],
                }),
                _pack("draft", release_state="draft"),
                _pack("no_mcp", surfaces=("api", "explore")),
                _pack("invalid_policy", policy={"pricing": "other", "query_profile": "standard_data"}),
            ]}), encoding="utf-8")

            packs = mcp_stdio._load_stdio_catalog_packs(path)
            facades = mcp_stdio._build_tool_facades(packs)

        self.assertEqual([pack["pack_id"] for pack in packs], ["published"])
        self.assertIn("published", facades)
        self.assertIn("geography", facades)
        self.assertNotIn("draft", facades)
        self.assertNotIn("no_mcp", facades)
        self.assertNotIn("invalid_policy", facades)
        self.assertEqual([item["name"] for item in mcp_stdio.prompt_definitions(packs)], ["sample_prompt"])

    def test_missing_or_invalid_catalog_is_empty(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "missing.json"
            self.assertEqual(mcp_stdio._load_stdio_catalog_packs(path), [])
            path.write_text("not json", encoding="utf-8")
            self.assertEqual(mcp_stdio._load_stdio_catalog_packs(path), [])

    def test_default_data_root_catalog_is_read_again_after_change(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "catalog.json"
            path.write_text(json.dumps({"packs": [_pack("first")]}), encoding="utf-8")
            with patch.dict("os.environ", {"DATA_ROOT": temporary}):
                self.assertEqual([p["pack_id"] for p in mcp_stdio._load_stdio_catalog_packs()], ["first"])
                path.write_text(json.dumps({"packs": [_pack("second")]}), encoding="utf-8")
                self.assertEqual([p["pack_id"] for p in mcp_stdio._load_stdio_catalog_packs()], ["second"])

    def test_empty_help_orients_stdio_callers_to_hosted_execution(self):
        output = []
        with patch.object(mcp_stdio, "_write", output.append):
            mcp_stdio._handle({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "get_tool_help", "arguments": {}},
            })
            mcp_stdio._handle({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": "get_tool_help", "arguments": {"topic": "remote_data"}},
            })
        overview = output[0]["result"]["structuredContent"]
        self.assertEqual(overview["help_topic"], "overview")
        self.assertEqual(overview["execution_endpoint"], mcp_stdio.HOSTED_URL)
        remote = output[1]["result"]["structuredContent"]
        self.assertEqual(remote["next_step"]["arguments"], {"catalog": "data", "delivery": "remote"})

    def test_empty_catalog_prompt_is_unavailable_and_returns_invalid_params(self):
        output = []
        with patch.object(mcp_stdio, "_load_stdio_catalog_packs", return_value=[]), patch.object(mcp_stdio, "_write", output.append):
            mcp_stdio._handle({"jsonrpc": "2.0", "id": 1, "method": "prompts/list"})
            mcp_stdio._handle({
                "jsonrpc": "2.0", "id": 2, "method": "prompts/get",
                "params": {"name": "unavailable"},
            })
        self.assertEqual(output[0]["result"]["prompts"], [])
        self.assertEqual(output[1]["error"]["code"], -32602)


if __name__ == "__main__":
    unittest.main()
