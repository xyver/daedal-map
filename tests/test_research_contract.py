"""Common research discovery behavior at larger catalog sizes."""

import json
from contracts.research import rank_catalog_packs, research_result_text


def test_discovery_ranks_pack_identity_before_incidental_mentions():
    packs = {f"other_{i}": {"short_description": "Census household income"} for i in range(199)}
    packs["country_census"] = {"title": "Country Census", "sources": [{"source_id": "surveys"}]}
    first = rank_catalog_packs("census household income", packs, set())
    assert len(first) == 200 and first[0]["pack_id"] == "country_census"
    assert first[0]["source_ids"] == ["surveys"]
    assert first == rank_catalog_packs("census household income", dict(reversed(packs.items())), set())
    assert rank_catalog_packs("unknown", packs, set()) == []
    assert rank_catalog_packs("explicit", packs, {"other_3"})[0]["pack_id"] == "other_3"


def test_large_contracts_keep_structured_detail_and_small_responses_keep_text():
    payload = dict(tool_name="get_research_pack", outcome="ok", available_source_ids=["a", "b"],
                   research_query_contract={"example": "x" * 20000})
    preview = json.loads(research_result_text(payload))
    assert preview["text_summary"] and preview["source_count"] == 2
    assert "research_query_contract" not in preview
    assert len(payload["research_query_contract"]["example"]) == 20000
    for row in [{"tool_name": "get_research_pack", "search": "income"}, {"rows": ["x"*20000]}]:
        assert json.loads(research_result_text(row)) == row


def test_source_version_lookup_limits_detail_reads_to_catalog_matches():
    from contracts.research import selected_source_details

    packs = {str(i): {"sources": [{"source_id": f"source_{i}"}]} for i in range(200)}
    reads = []

    def load(key):
        reads.append(key)
        return packs[key]

    selected = selected_source_details(packs, ["source_100", "source_199"], [], load)
    assert sorted(selected) == ["source_100", "source_199"]
    assert reads == ["100", "199"]
    assert selected_source_details(packs, ["missing"], [], load) == {}
    assert reads == ["100", "199"]


def test_corpus_checks_mixed_catalog_records_and_never_returns_partial_approval():
    from contracts.research import prepare_corpus

    rows = [{"pack_id": "a", "source_ids": ["x"]}, {"pack_id": "b", "sources": [{"source_id": "y"}]}]
    pairs = [{"pack_id": "a", "source_id": "x"}, {"pack_id": "b", "source_id": "y"}]

    def check():
        return prepare_corpus({"sources": pairs}, {"packs": rows}, lambda row: {"get_data": "free"}, free_only=True)

    assert check()["allowed_source_ids"] == ["x", "y"]
    rows[1].update(sources=None, source_ids="xyz")
    result = check()
    assert result["error"]["code"] == "source_not_verified" and "allowed_source_ids" not in result
