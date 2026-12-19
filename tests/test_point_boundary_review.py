"""Warnings concern exact spatial matches before administrative identity backfill."""
from mapmover.geometry_handlers import _merge_point_geometry_reviews
from mapmover.runtime.admin_spine_query import _geometry_review, temporal_point_review


def test_source_parent_absent_or_different():
    child = dict(loc_id="A-B-C", admin_level=2, parent_id="A-B")
    for hits in ([], ["A-D"]):
        review = _geometry_review({1: hits, 2: ["A-B-C"]}, [child])
        assert review["geometry_review_notice"] == "Double-check boundary"
        assert review["geometry_review_required"]
        assert review["issues"][0]["parent_loc_id"] == "A-B"
        assert review["issues"][0]["covering_parent_loc_ids"] == hits
        assert _merge_point_geometry_reviews(None, review, review) == review
    assert not _geometry_review({1: ["A-B"]}, [child])
    assert not _geometry_review({}, [dict(child, parent_id="A-NULL")])


def test_keep_overlap_and_parent_disagreement_together():
    same = _geometry_review({0: ["AAA", "BBB"]})
    dated = temporal_point_review([dict(loc_id="AAA-1-2", admin_level=2, parent_id="AAA-1")], [])
    merged = _merge_point_geometry_reviews(same, dated)
    assert merged["conflicts"] == same["conflicts"]
    assert merged["issues"] == dated["issues"]
    assert merged["geometry_review_required"]


def test_deep_review_preserves_shallow_findings_and_temporal_matches():
    raw = dict(reason="multiple_exact_matches", admin_level=1, loc_ids=["B", "C"])
    rows = [dict(loc_id="B", admin_level=1, parent_id="A"),
            dict(loc_id="D", admin_level=2, parent_id="C")]
    review = temporal_point_review(rows, [raw])
    assert review["issues"][0] == raw
    assert review["geometry_review_required"]
    assert [v.get("loc_id") for v in review["issues"][1:]] == ["B"]
    rows.append(dict(loc_id="F", admin_level=4, parent_id="E"))
    deep = temporal_point_review(rows, review["issues"])
    assert [v.get("loc_id") for v in deep["issues"][1:]] == ["B", "F"]
