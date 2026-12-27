"""Compare decennial land overlap without inferring identity, population or legal succession."""

from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mapmover.runtime import reference_graph as graph
from mapmover.runtime import tract_comparisons as tracts
from mapmover.runtime.census_comparisons import comparison_warnings

A = "USA-IN-039-000800"
B = "USA-IN-039-000801"
C = "USA-IN-039-000802"
D = "USA-IN-039-000803"
X = "USA-IN-113-972100"
S = "USA-IN-039-001000"


@pytest.fixture
def bank(tmp_path, monkeypatch):
    raw = [(2000, A, B, 30, 100, 30), (2000, A, C, 70, 100, 70),
           (2000, S, S, 80, 80, 80), (2010, B, B, 30, 30, 30),
           (2010, C, D, 69, 70, 69), (2010, C, X, 1, 70, 101),
           (2000, X, X, 100, 100, 100), (2010, X, X, 100, 100, 101),
           (2010, S, S, 80, 80, 80)]
    rows = [dict(from_year=y, to_year=y + 10, from_loc_id=old, to_loc_id=new, part_land_m2=n,
                 from_land_m2=left, to_land_m2=right, part_water_m2=0, source_line=i)
            for i, (y, old, new, n, left, right) in enumerate(raw, 1)]
    path = tmp_path / "links.parquet"
    pq.write_table(pa.Table.from_pylist(rows), path)
    pin = sha256(path.read_bytes()).hexdigest()
    record = dict(contract="tract_relationships_v1", file=path.name, sha256=pin, rows=len(rows),
                  sources=[dict(from_year=y, to_year=y+10, rows=sum(r[0] == y for r in raw),
                                url="https://www.census.gov/") for y in (2000, 2010)])
    manifest = dict(output_hashes={path.name: pin}, tract_relationships=record)
    monkeypatch.setattr(graph, "graph_roots_for_loc_id", lambda _: [tmp_path])
    monkeypatch.setattr(graph, "_graph_json", lambda path: manifest)
    monkeypatch.setattr(tracts, "is_cloud_mode", lambda: False)
    return path


def test_direct_links_and_lifecycle(bank):
    evidence = graph.lifecycle_info(A)["tract_relationships"][0]
    assert evidence["land_comparison"] == "discontinued_code"
    assert [r["from_land_share"] for r in evidence["links"]] == [.7, .3]
    assert all(r["to_land_share"] == 1 for r in evidence["links"])
    assert tracts.direct_links([X], 2020)[X]["land_comparison"] == "negligible_land_change"
    assert tracts.direct_links([C], 2020)[C]["land_comparison"] == "discontinued_code"
    assert tracts.direct_links([X], 2020)[X]["land_share_threshold"] == .99
    rows = [{"loc_id": S}, {"loc_id": X}]
    note, = comparison_warnings("usa_census_acs5_tract_summary", rows, {"start": 2012, "end": 2024})
    assert note["tract_counts"] == {"same_reported_land": 1, "negligible_land_change": 1}
    assert rows[0]["tract_land_comparison"]["2020"] == "same_reported_land"


def test_county_closure_pagination_and_reversal(bank):
    page = tracts.compare_tracts("USA-IN-039", 2000, 2020, limit=1)
    group, = page["groups"]
    assert group["from_ids"] == [A, X] and group["via_2010_ids"] == [B, C, X]
    assert group["to_ids"] == [B, D, X] and group["crosses_county"]
    assert page["summary"]["from_ids"] == {"members": 3, "inside_request": 2}
    assert page["truncated"] and page["next_offset"] == 1
    second = tracts.compare_tracts("USA-IN-039", 2000, 2020, offset=1)
    assert second["groups"][0]["from_ids"] == [S] and second["next_offset"] is None
    reverse = tracts.compare_tracts(D, 2020, 2000)["groups"][0]
    assert reverse["from_ids"] == group["to_ids"] and reverse["to_ids"] == group["from_ids"]
    assert tracts.compare_tracts(A, 2000, 2010)["groups"][0]["relationship"] == "split"


def test_filtered_links_are_explicit_and_small_new_tracts_survive(bank):
    group, = tracts.compare_tracts(A, 2000, 2020, min_share=.05)["groups"]
    assert group["to_ids"] == [B, D] and group["caution"] == "filtered_links"
    assert not group["all_land_links_retained"]


def test_no_silent_missing_or_bad_data(bank):
    assert tracts.compare_tracts(A, 2009, 2024)["error"]["code"] == "invalid_tract_query"
    assert tracts.compare_tracts("USA-IN-099", 2000, 2020)["error"]["code"] == "tract_not_covered"
    bank.write_bytes(b"bad checksum")
    assert tracts.compare_tracts(A, 2000, 2020)["error"]["code"] == "tract_relationships_unavailable"


def test_do_not_bridge_a_missing_middle_or_water_only_link():
    groups = tracts._components([(2000, A, S, 1, 1, 1), (2010, S, X, 0, 0, 0)], A, 2000, 2020, 0)
    assert groups[0]["relationship"] == "incomplete"
    assert groups[0]["to_ids"] == [] and not groups[0]["all_land_links_retained"]


def test_launcher_install(bank, monkeypatch):
    import json
    from mapmover import paths
    from mapmover.runtime import geometry_catalog
    monkeypatch.setattr(paths, "DATA_ROOT", bank.parent)
    monkeypatch.setattr(graph, "graph_root_for_loc_id", lambda _: None)
    name = "geometry/countries/USA/releases/1.4.7/reference_graph/manifest.json"
    path = bank.parent / name
    path.parent.mkdir(parents=True)
    (path.parent / bank.name).write_bytes(bank.read_bytes())
    path.write_text(json.dumps(dict(graph._graph_json(None), country="USA")))
    profile = dict(country_code="USA", release_version="1.4.7", release_status="installed_reference",
                   reference_graph_manifest=name, reference_graph_manifest_sha256=sha256(path.read_bytes()).hexdigest())
    monkeypatch.setattr(geometry_catalog, "load_geometry_catalog", lambda: {"country_profiles": [profile]})
    assert tracts.compare_tracts(A, 2000, 2010)["groups"][0]["to_ids"] == [B, C]
    profile["reference_graph_manifest_sha256"] = "0" * 64
    assert tracts.compare_tracts(A, 2000, 2010)["error"]["code"] == "tract_relationships_unavailable"
    monkeypatch.setattr(tracts, "is_cloud_mode", lambda: True)
    assert tracts._bank() is None


def test_different_dates_and_directional_evidence(bank):
    from mapmover.runtime.geography_relationships import compare_geographies
    def identity(loc, when):
        return {"loc_id": loc, "lifecycle_status": "reference_graph_versioned",
                "valid_at_requested_time": True,
                "tract_relationships": [tracts.direct_links([loc], 2010)[loc]]}
    kwargs = dict(resolution_fetcher=lambda loc: {"ok": True, "loc_id": loc}, identity_fetcher=identity)
    for left, right, first, last in [(A, B, 2009, 2012), (B, A, 2012, 2009)]:
        result = compare_geographies(left, right, left_as_of=f"{first}-01-01", right_as_of=f"{last}-01-01", **kwargs)
        assert result["temporal_relation"] == "different_reference_dates"
        assert result["spatial_relation"] == "not_evaluated"
        assert result["tract_relationship"]["from_loc_id"] == A
        assert result["tract_relationship"]["to_loc_id"] == B
        assert result["tract_relationship"]["from_land_share"] == .3


def test_ct_unique_hash_and_series_warning(tmp_path, monkeypatch):
    old = "USA-CT-003-502100"
    new = "USA-CT-110-502100"
    path = tmp_path / "ct.parquet"
    rows = [dict(loc_id=loc, first_y=year, last_y=year, geometry_hash="abc")
            for loc, year in ((old, 2021), (new, 2022))]
    pq.write_table(pa.Table.from_pylist(rows), path)
    index = tracts._ct_index(path, "first")
    assert index[old] == index[new] and index[old]["to_loc_id"] == new
    monkeypatch.setattr(tracts, "ct_tract_links", lambda: index)
    data = [{"loc_id": old}]
    warning, = comparison_warnings("usa_census_acs5_tract_b17001", data, {"start": 2021, "end": 2024})
    assert warning["linked_pairs"] == 1 and data[0]["related_tract_id"] == new
    assert not comparison_warnings("usa_census_acs5_tract_b17001", data, {"value": 2021})
    for loc, year in ((old, 2024), (new, 2021)):
        note, = comparison_warnings("usa_census_acs5_tract_b17001", [], {"value": year}, [loc])
        assert note["examples"] == [index[old]]
    assert not comparison_warnings("usa_census_acs5_tract_b17001", [], {"value": 2022}, [new])
    evidence = tracts.pair_evidence({"loc_id": new, "tract_recode": index[new]},
                                    {"loc_id": old}, None, None)
    assert "2021 and 2022 only" in evidence["comparison_scope"]
    rows.append(dict(rows[-1], loc_id="USA-CT-120-502100"))
    pq.write_table(pa.Table.from_pylist(rows), path)
    assert tracts._ct_index(path, "different") == {}


@pytest.mark.parametrize("old,new,middle", [(A, D, C), (S, S, S)])
def test_compare_two_editions_via_2010_in_either_order(bank, old, new, middle):
    from mapmover.runtime.geography_relationships import compare_geographies
    def identity(loc, when):
        return dict(graph.lifecycle_info(loc), loc_id=loc, lifecycle_status="reference_graph_versioned",
                    valid_at_requested_time=True)
    kwargs = dict(resolution_fetcher=lambda loc: {"ok": True, "loc_id": loc}, identity_fetcher=identity)
    for left, right, start, end in [(old, new, 2000, 2024), (new, old, 2024, 2000)]:
        answer = compare_geographies(left, right, left_as_of=f"{start}-01-01",
                                     right_as_of=f"{end}-01-01", **kwargs)
        evidence = answer["tract_relationship"]
        path, = evidence["paths"]
        assert path["via_loc_id"] == middle
        assert [step["to_year"] for step in path["steps"]] == [2010, 2020]
        assert "from_land_share" not in evidence
    assert "tract_relationship" not in compare_geographies(
        A, S, left_as_of="2000-01-01", right_as_of="2024-01-01", **kwargs)
    assert compare_geographies(S, S, left_as_of="2012-01-01", right_as_of="2024-01-01",
                               **kwargs)["tract_relationship"]["basis"] == "census_tract_relationship"


def test_undated_retired_code_distinguishes_unknown_tract(monkeypatch):
    from mapmover.runtime import reference_exchange, detail_temporal_mcp
    monkeypatch.setattr(graph, "identity", lambda loc: {"valid_to": "2020-01-01"} if loc == A else None)
    monkeypatch.setattr(detail_temporal_mcp, "coverage", lambda *args, **kw: {"source_years": [2010, 2019]})
    resolve = reference_exchange.resolve_reference
    error = resolve(from_system="us_census_geoid", value="18039000800")["error"]
    assert error["historical_candidates"][0]["suggested_as_of"] == "2019-01-01"
    unknown = resolve(from_system="us_census_geoid", value="18039999999")["error"]
    assert "historical_candidates" not in unknown


def test_retired_tract_conversion_uses_requested_edition(monkeypatch):
    from mapmover.runtime import reference_exchange, detail_temporal_mcp, detail_temporal_release
    monkeypatch.setattr(graph, "identity", lambda loc: {})
    monkeypatch.setattr(detail_temporal_mcp, "selected", lambda loc: ({}, {}))
    def lookup(selection, level, loc, *, as_of):
        assert (level, loc) == (3, "USA-IN-039-002200")
        if as_of != "2015-01-01":
            raise KeyError(loc)
        return {"source_year": 2015}
    monkeypatch.setattr(detail_temporal_release, "read_identity_metadata", lookup)
    answers = reference_exchange.convert_references_batch([
        dict(from_system="us_census_geoid", value="18039002200", to_system="daedalmap.loc_id", as_of=year)
        for year in ("2015", "2024")])
    assert answers[0]["results"][0]["value"] == "USA-IN-039-002200"
    assert answers[0]["from"]["source_vintage"] == "census_2015"
    assert not answers[1]["ok"]


def test_local_tract_page_size_is_scoped_to_installed_work(bank):
    from mapmover.resource_policy import request_resources

    def page(limit):
        return tracts.compare_tracts("USA-IN-039", 2000, 2020, limit=limit)

    assert page(101)["error"]["code"] == "invalid_tract_query"
    with request_resources(local=True):
        assert page(10000)["groups"] == page(100)["groups"]
        for bad in (0, -1, False, 1.5):
            assert page(bad)["error"]["code"] == "invalid_tract_query"
    assert page(101)["error"]["code"] == "invalid_tract_query"
