"""Local Research sees new launcher downloads without a service restart."""

import json
import asyncio
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pandas as pd


PUBLIC_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PUBLIC_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import research_mcp_module as research  # noqa: E402
import research_bundle  # noqa: E402

from mapmover import api_query_runtime  # noqa: E402
from mapmover.runtime import order_executor_runtime  # noqa: E402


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


def test_installed_explore_rows_match_local_research_with_separate_limits():
    source_id = "sample"
    source = {
        "source_id": source_id, "pack_id": "sample_pack",
        "path": "global/sample", "catalog_surfaces": ["explore", "downloadable"],
        "runtime_primary_file": "yearly.parquet", "location_field": "loc_id",
        "temporal_coverage": {"field": "year", "granularity": "yearly"},
        "metrics": {"value": {"name": "Value"}},
        "default_limit": 2, "max_limit": 2,
    }
    with TemporaryDirectory() as temp, patch("mapmover.storage_mode.get_runtime_mode", return_value="local"):
        root = Path(temp)
        source_dir = root / "global" / source_id
        source_dir.mkdir(parents=True)
        (root / "catalog.json").write_text(json.dumps({"sources": [source]}), encoding="utf-8")
        (source_dir / "metadata.json").write_text(json.dumps(source), encoding="utf-8")
        pd.DataFrame({
            "loc_id": ["EGY", "KEN", "NGA", "ZAF"],
            "year": [2020] * 4,
            "value": [1, 2, 3, 4],
        }).to_parquet(source_dir / "yearly.parquet")
        research.set_local_data_source(root)
        try:
            with (
                patch.object(api_query_runtime, "load_catalog", return_value={"sources": [source]}),
                patch.object(api_query_runtime, "load_source_metadata", return_value=source),
                patch.object(api_query_runtime, "get_source_path", return_value=source_dir),
                patch.object(order_executor_runtime, "load_source_metadata", return_value=source),
                patch.object(order_executor_runtime, "_get_source_path", return_value=source_dir),
            ):
                assert api_query_runtime.get_api_source_spec(source_id) is None
                assert api_query_runtime.get_explore_source_spec(source_id) == research._local_source_spec(source_id)
                frame, _ = order_executor_runtime.load_source_data(
                    source_id, year=2020, columns=["loc_id", "year", "value"],
                    requested_limit=3,
                )
                result = research.query_research_source_data(
                    source_ids=[source_id],
                    query={"source_id": source_id, "metrics": ["value"],
                           "filters": {"time": {"value": 2020}}, "limit": 2},
                )
                assert result["outcome"] == "ok", result
                assert result["row_count"] == 2
                assert len(frame) == 3
                assert result["rows"] == frame[["loc_id", "year", "value"]].head(2).to_dict("records")
                too_many = research.query_research_source_data(
                    source_ids=[source_id],
                    query={"source_id": source_id, "metrics": ["value"],
                           "filters": {"time": {"value": 2020}}, "limit": 3},
                )
                assert too_many["error"]["code"] == "result_too_large"
        finally:
            research.set_local_data_source(None)
