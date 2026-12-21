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
    assert tracts.direct_links([X], 2020)[X]["land_comparison"] == "land_overlap_differs"
    rows = [{"loc_id": S}, {"loc_id": X}]
    note, = comparison_warnings("usa_census_acs5_tract_summary", rows, {"start": 2012, "end": 2024})
    assert note["tract_counts"] == {"same_reported_land": 1, "land_overlap_differs": 1}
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
    monkeypatch.setattr(paths, "DATA_ROOT", bank.parent)
    monkeypatch.setattr(graph, "graph_root_for_loc_id", lambda _: None)
    package = "united-states-reference-lite"
    root = bank.parent / "geometry_downloads" / package
    member = "reference/tract_relationships.parquet"
    path = root / member
    path.parent.mkdir(parents=True)
    path.write_bytes(bank.read_bytes())
    record = dict(graph._graph_json(None)["tract_relationships"], file=member)
    row = dict(archive_path=member, component="reference", sha256=record["sha256"], size_bytes=path.stat().st_size)
    meta = dict(profile="downloadable_geometry_package", country_code="USA", package_id=package,
                package_tier="lite", files=[row], tract_relationships=record)
    sidecar = root / "geometry.json"
    sidecar.write_text(json.dumps(meta))
    assert tracts.compare_tracts(A, 2000, 2010)["groups"][0]["to_ids"] == [B, C]
    row["sha256"] = "0" * 64
    sidecar.write_text(json.dumps(meta))
    assert tracts.compare_tracts(A, 2000, 2010)["error"]["code"] == "tract_relationships_unavailable"
    monkeypatch.setattr(tracts, "is_cloud_mode", lambda: True)
    assert tracts._bank() is None
