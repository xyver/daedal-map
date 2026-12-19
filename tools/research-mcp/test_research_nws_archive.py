"""Research queries over an installed NWS edition and an object cache."""
import asyncio
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import research_mcp_module as research
from mcp_source_root_shared import MCPSourceRoot
from mapmover.runtime import nws_archive


PRODUCT = "202512312359-KBOU-WUUS55-SVRBOU"
SEARCH = {"region_ids": ["USA-CO-031"], "spatial_mode": "targeted", "time": {"value": "2026-01-01"}}
TEXT = {"equals": {"product_id": PRODUCT}}


@pytest.fixture
def installation(tmp_path, monkeypatch):
    monkeypatch.setenv("DAEDALMAP_DOWNLOADED_MCP_SOURCE", "1")
    root = tmp_path / "archive"
    root.mkdir()
    entry = dict(source_id=nws_archive.SOURCE, pack_id="nws_alerts", path="archive")
    (tmp_path / "catalog.json").write_text(json.dumps({"sources": [entry]}))
    members = []

    def write(name, rows):
        path = root / name
        path.parent.mkdir(exist_ok=True, parents=True)
        pq.write_table(pa.Table.from_pylist(rows), path)
        members.append(name)

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    write("events_with_zones.parquet", [
        dict(event_id=i, event="Warning", loc_id="USA-CO-031", geometry_mode="zone") for i in ["a", "b"]])
    write("lifecycle.parquet", [
        dict(event_id=i, in_map=True, warning_id="w", product_id=PRODUCT, identity_status="ok",
             status="NEW", effective_start=start, effective_end=start + timedelta(hours=1),
             product_issued_at=start, interval_basis="source", wfo="BOU", phenomenon_code="SV",
             significance_code="W") for i in ["a", "b"]])
    write("spatial/explicit_areas.parquet", [
        dict(event_id=i, loc_id="USA-CO-031", evidence="direct", boundary_year=2026) for i in ["a", "b"]])
    write("text_hydration/bulletin_index.parquet", [
        dict(product_id=PRODUCT, file="yearly/2026_finished.parquet", row_index=0, fetch_status="ok")])
    write("text_hydration/yearly/2026_finished.parquet", [
        dict(product_id=PRODUCT, fetch_status="ok", raw_text="Test bulletin")])
    metadata = dict(entry, archive_query_version=1, runtime_primary_file=members[0],
                    support_files=members[1:], metrics={m: {} for m in nws_archive.MODES},
                    temporal_coverage=dict(start="2025-01-01", end="2026-01-02"),
                    archive_query=dict(search=dict(pack_id="nws_alerts", metrics=["alerts"], filters=SEARCH)))
    (root / "metadata.json").write_text(json.dumps(metadata))
    research.set_downloaded_data_source(MCPSourceRoot.local(tmp_path))
    try:
        yield root
    finally:
        research.set_local_data_source(None)


def query(metric, filters, **extra):
    payload = dict(source_id=nws_archive.SOURCE, filters=filters, metrics=[metric], **extra)
    return asyncio.run(research.call_tool_async("query_research_source_data",
                                                 dict(pack_ids=["nws_alerts"], query=payload)))


def test_archive_modes_and_paging(installation):
    contract = research.get_research_pack("nws_alerts")["research_query_contract"]["sources"][0]
    example = contract["archive_query"]["search"]
    assert example["source_id"] == nws_archive.SOURCE and "pack_id" not in example
    assert query("alerts", SEARCH)["rows"][0]["matching_states"] == 2
    assert query("event_count", SEARCH)["rows"][0]["event_count"] == 1
    first = query("revisions", SEARCH, limit=1)
    assert first["row_count"] == 1 and first["next_offset"] == 1
    second = query("revisions", SEARCH, limit=1, offset=first["next_offset"])
    assert not second["has_more"] and second["rows"][0]["event_id"] == "b"
    assert query("bulletin_text", dict(TEXT, bulletin_offset=5))["rows"][0]["raw_text"] == "bulletin"
    assert contract["max_limit"] is None
    assert query("alerts", SEARCH, limit=501)["row_count"] == 1
    for bad in (query("alerts", SEARCH, limit=0), query("bulletin_text", TEXT, offset=1),
                query("alerts", dict(SEARCH, equals={"loc_id": "USA-CO-031"}))):
        assert bad["error"]["code"] == "invalid_archive_query"


def test_requires_selected_pack_and_declared_members(installation):
    path = installation / "metadata.json"
    metadata = json.loads(path.read_text())
    metadata["support_files"] = ["text_hydration/bulletin_index.parquet"]
    path.write_text(json.dumps(metadata))
    assert query("bulletin_text", TEXT)["error"]["code"] == "archive_unavailable"
    metadata["pack_id"] = "other"
    path.write_text(json.dumps(metadata))
    assert query("alerts", SEARCH)["error"]["code"] == "source_not_api_ready"


def test_cloud_reads_only_query_members(installation, monkeypatch, tmp_path):
    source = MCPSourceRoot.cloud(bucket="test", prefix="staging", cache_dir=tmp_path / "cache")
    reads = []

    def cached(self, name):
        reads.append(name)
        target = self.cache_dir / f"object{len(reads)}.parquet"
        target.hardlink_to(tmp_path / name)
        return target

    monkeypatch.setattr(MCPSourceRoot, "local_file", cached)
    monkeypatch.setattr(MCPSourceRoot, "read_json", lambda self, name: json.loads((tmp_path / name).read_text()))
    research.set_downloaded_data_source(source)
    assert query("bulletin_text", TEXT)["rows"][0]["raw_text"] == "Test bulletin"
    assert reads == ["archive/text_hydration/bulletin_index.parquet",
                     "archive/text_hydration/yearly/2026_finished.parquet"]
    assert query("event_count", SEARCH)["rows"][0]["event_count"] == 1
    assert not any(item.is_dir() for item in source.cache_dir.iterdir())
