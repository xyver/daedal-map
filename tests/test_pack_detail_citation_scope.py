"""Source citations for narrowed pack detail."""

from mapmover.routes.mcp import _pack_detail_citation_source_ids


def test_metric_pack_citation_uses_only_metric_sources() -> None:
    payload = {"metrics": [{"metric_id": "gdp_current_usd",
        "occurrences": [{"source_id": "wb_economy"}]}]}
    all_sources = ["wb_debt", "wb_economy", "wb_health"]
    assert _pack_detail_citation_source_ids(
        {"metrics": ["gdp_current_usd"]}, payload, all_sources
    ) == ["wb_economy"]
    assert _pack_detail_citation_source_ids({}, payload, all_sources) == all_sources
