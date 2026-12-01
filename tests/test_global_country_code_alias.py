"""Shared country-code alias matching against selected Global Admin 0 identities."""

from mapmover.name_standardizer import NameStandardizer
from mapmover.runtime.geography_reference import load_country_code_aliases
from mapmover.runtime.reference_exchange import resolve_reference, resolve_references_batch
from mapmover.runtime.reference_identification import identify_reference_system


def test_kosovo_code_alias_uses_shared_global_identity(monkeypatch):
    from mapmover.runtime import global_admin0_query

    requested_codes = []

    def identities(codes):
        requested_codes.append(list(codes))
        return {"XKS": {"name": "Kosovo", "source_system": "global_full"}}

    monkeypatch.setattr(global_admin0_query, "load_global_admin0_identities", identities)
    assert load_country_code_aliases()["XKX"] == "XKS"
    assert NameStandardizer().get_country_code("XKX") == "XKS"

    single = resolve_reference(from_system="geoboundaries.code", value="XKX")
    assert single["ok"] is True
    assert single["input"] == "XKX"
    assert single["resolved_loc_id"] == "XKS"
    assert single["match_type"] == "admin_spine_code_alias"

    batch = resolve_references_batch([
        {"from_system": "geoboundaries.code", "value": "XKX"},
        {"from_system": "geoboundaries.code", "value": "XKS"},
    ])
    assert [row["resolved_loc_id"] for row in batch] == ["XKS", "XKS"]
    assert [row["match_type"] for row in batch] == ["admin_spine_code_alias", "admin_spine_exact"]

    identified = identify_reference_system(
        ["XKX"],
        expected={"system": "geoboundaries.code", "geo_level": "admin_0"},
        country_scope="GLOBAL",
    )
    assert identified["status"] == "matched"
    assert identified["candidates"][0]["sample_matches"] == [
        {"identifier": "XKX", "loc_ids": ["XKS"], "geo_level": "admin_0"}
    ]
    assert requested_codes == [["XKS"], ["XKS"], ["XKS"]]