"""Local Research sees new launcher downloads without a service restart."""

import json
import asyncio
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


PUBLIC_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PUBLIC_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import research_mcp_module as research  # noqa: E402
import research_bundle  # noqa: E402


def test_catalog_change_refreshes_visible_packs_and_details():
    with TemporaryDirectory() as temp, patch("mapmover.storage_mode.get_runtime_mode", return_value="local"):
        root = Path(temp)
        catalog_path = root / "catalog.json"
        source_dir = root / "global" / "sample"
        source_dir.mkdir(parents=True)
        (source_dir / "metadata.json").write_text(
            json.dumps({"source_id": "sample", "source_name": "Sample", "data_type": "metrics"}),
            encoding="utf-8",
        )
        catalog_path.write_text(
            json.dumps({"sources": [{"source_id": "sample", "path": "global/sample"}]}),
            encoding="utf-8",
        )
        research.set_local_data_source(root)
        try:
            scan = research.where_is_research_data()
            assert scan["catalog_kind"] == "local_installed"
            assert scan["next_recommended_tool"] == "get_catalog"
            assert scan["pack_ids"] == ["local_data"]
            assert scan["source_ids"] == ["sample"]
            directory = research.get_research_catalog("data")
            assert directory["packs"][0]["pack_id"] == "local_data"
            assert directory["next_recommended_tool"] == "search_research_sources"
            assert directory["packs"][0]["source_ids"] == ["sample"]
            assert research.call_tool("get_catalog", {"catalog": "data"})["pack_count"] == 1
            response = asyncio.run(research_bundle.handle_jsonrpc_dict({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "get_catalog", "arguments": {"catalog": "data"}},
            }))
            assert json.loads(response.body)["result"]["structuredContent"]["packs"][0]["pack_id"] == "local_data"
            catalog_path.write_text(
                json.dumps({"sources": [{"source_id": "sample", "path": "global/sample", "pack_id": "new_download"}]}),
                encoding="utf-8",
            )
            assert "new_download" in research.where_is_research_data()["pack_ids"]
            assert research.get_research_catalog("data")["packs"][0]["pack_id"] == "new_download"
            assert research.get_research_pack(pack_id="new_download")["outcome"] == "ok"
        finally:
            research.set_local_data_source(None)
        unconfigured = research.where_is_research_data()
        assert unconfigured["active_data_source"] == "unconfigured"
        assert unconfigured["next_recommended_tool"] == "where_is_research_data"


def test_pack_search_only_reads_catalog_and_does_not_change_source_selection():
    packs = [{"pack_id": f"sample_{i}", "title": "Rain data", "sources": [{"source_id": f"station_{i}"}]}
             for i in range(200)]
    with patch.object(research, "_load_catalog", return_value={"packs": packs}) as load, \
         patch.object(research, "_load_pack_detail", side_effect=AssertionError("unexpected detail scan")):
        result = research.search_research_sources("rain", limit=2)
        assert result["needs_confirmation"] and len(result["matches"]) == 2
        assert result["matches"][0]["source_ids"] == ["station_0"]
        assert load.call_count == 1


def test_source_query_uses_explicit_boundary_without_mutating_input():
    query = {"source_id": "a"}
    with patch.object(research, "_source_ids_for_pack", return_value=["a", "b"]):
        result = research._prepare_source_data_query(source_ids=None, pack_ids=["pack"], query=query, limit=4)
        assert result["boundary_source_ids"] == ["a", "b"] and result["payload"]["limit"] == 4
        assert "limit" not in query
        denied = research._prepare_source_data_query(source_ids=["b"], pack_ids=None, query=query, limit=4)
        assert denied["error"]["code"] == "source_outside_boundary"
