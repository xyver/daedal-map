"""Parity contracts for optional disaster projections and release progression frames."""
from dataclasses import replace
import json
import pandas as pd
import pytest

from mapmover import api_query_runtime as api
from mapmover.runtime import event_payload_service as detail


def test_index_preserves_event_grain_and_match_provenance(tmp_path, monkeypatch):
    source = tmp_path / "data/sources/wildfires_events"
    source.mkdir(parents=True)
    events = source / "events.parquet"
    pd.DataFrame([
        ("a","CAN-ON",2023,2), ("b","USA-WA",2023,7),
        ("c","CAN-ON",2024,3), ("d","CAN-NS",2023,7),
    ],columns=["event_id","loc_id","year","size"]).to_parquet(events)
    pd.DataFrame([("a","CAN-ON-A"), ("b","CAN-ON-A"), ("b","CAN-ON-B")],
                 columns=["event_id","affected_loc_id"]).to_parquet(source/"event_areas.parquet")
    pd.DataFrame([
        ("a","CAN-ON",2023,2,True,False), ("a","CAN-ON-A",2023,2,False,True),
        ("b","USA-WA",2023,7,True,False), ("b","CAN-ON-A",2023,7,False,True),
        ("b","CAN-ON-B",2023,7,False,True), ("c","CAN-ON",2024,3,True,False),
        ("d","CAN-NS",2023,7,True,False),
    ],columns=["event_id","region","year","size","is_origin","is_affected"]).to_parquet(source/"region_lookup.parquet")
    meta=dict(pack_id="wildfires",runtime_primary_file="events.parquet",data_type="events",
              affected_area_file="event_areas.parquet",time_field="year",location_field="loc_id",
              temporal_coverage={"field":"year","granularity":"yearly"})
    monkeypatch.setattr(api,"get_source_path",lambda _:str(source))
    monkeypatch.setattr(api,"get_source_parquet_path",lambda _:events)
    def spec():
        return api._build_dynamic_source_spec("wildfires_events",catalog_source=meta,
            metadata_override=meta,parquet_path_override=events)
    old=spec()
    assert old.region_lookup_path is None
    meta["event_region_lookup"]="region_lookup.parquet"
    new=spec()
    assert new.region_lookup_path==source/"region_lookup.parquet"
    seen=[]
    original=api.dataset_queries._event_source
    def record(path):
        seen.append(isinstance(path,api.dataset_queries.RegionalEvents))
        return original(path)
    monkeypatch.setattr(api.dataset_queries,"_event_source",record)
    def check(columns,regions=("can-on","CAN-ON-A"),**kw):
        def run(s):
            return api.execute_dataset_query(s,select_columns=columns,exact_filters={"year":2023},
                hierarchical_prefix_filters={"loc_id":list(regions)},**kw)
        before,after=run(old),run(new)
        assert json.dumps(before,default=list,sort_keys=True)==json.dumps(after,default=list,sort_keys=True)
        return after
    order=[("size","desc"),("event_id","asc")]
    assert check(["event_id","size"],sort_items=order,limit=1)==[{"event_id":"b","size":7}]
    assert seen[-1]
    assert check(["event_id"],sort_items=order,limit=1,offset=1)==[{"event_id":"a"}]
    assert check(["event_id"],count_only=True)==[{"row_count":2}]
    assert seen[-1]
    assert check(["event_id"],regions=["CAN-BC"])==[]
    rows=check(["event_id","loc_id"],include_match_reason=True,include_matched_region_ids=True,
               sort_items=[("event_id","asc")])
    assert not seen[-1]
    assert [(r["event_id"],r["matched_via"]) for r in rows]==[("a","origin"),("b","affected_area")]
    assert rows[1]["loc_id"]=="USA-WA"
    monkeypatch.setattr("mapmover.data_loading.get_api_catalog_pack",lambda _: {
        "product_policy":{"pricing":"free","query_profile":"event_data"}})
    metric={"event_count":api.ApiMetricSpec("event_count","event_count","")}
    old=replace(old,metrics=metric)
    new=replace(new,metrics=metric)
    assert check(["year","event_count"])==[{"year":2023,"event_count":2}]
    assert seen[-1]


def test_selected_fire_frames_and_last_day(tmp_path, monkeypatch):
    path=tmp_path/"data/sources/wildfire_reviewed_events/events.parquet"
    path.parent.mkdir(parents=True)
    frames=tmp_path/"data/packs/wildfires/data/sources/gfa/progression/frames_2023.parquet"
    frames.parent.mkdir(parents=True)
    fire="gfa:2023:42"
    pd.DataFrame([dict(event_id=fire,year=2023)]).to_parquet(path)
    pd.DataFrame([dict(event_id=event,date=f"2024-01-0{day}",day_num=day,
        frame_part_id=part,area_km2=day,derived_frame_polygon_geojson=json.dumps(
            {"type":"Polygon","coordinates":[[[0,0],[0,day],[day,day],[0,0]]]}))
        for event,day,part in [(fire,2,4),(fire,1,1),(fire,2,3),("other",1,1)]]).to_parquet(frames)
    candidate=dict(pack_id="wildfires",source_id="wildfire_reviewed_events",parquet_path=path)
    monkeypatch.setattr(detail,"_get_exact_event_candidates",lambda *a,**kw:[candidate])
    args=dict(pack_id="wildfires",source_id=candidate["source_id"],include=["observations","geometry"],limit=1)
    event=detail.get_event_payload(fire,geometry_mode="timeline",**args)
    assert event["observations"]["truncated"] and event["observations"]["rows"][0]["day_num"]==1
    assert "perimeter" not in event["observations"]["rows"][0]
    assert event["geometry"]["truncated"] and event["geometry"]["count"]==1
    current=detail.get_event_payload(fire,**args)["geometry"]
    assert current["part_count"]==2 and current["frame"]["day_num"]==2
    assert not detail._event_observations(candidate,{"event_id":"mtbs:1","year":2023},limit=5)["available"]


def test_footprint_summary_uses_index_without_opening_polygons(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from mapmover.queries.disaster_footprints import footprint

    rows = [dict(event_id="quake", basis=f"modeled_mmi_floor_{n}", mmi_floor=n,
                 area_km2=100 / n, part="missing", row_group=0, row_offset=i)
            for i, n in enumerate([10, 2])]
    pq.write_table(pa.Table.from_pylist(rows), tmp_path / "event_lookup.parquet")
    result = footprint(tmp_path, "quake", 5, summary=True)
    assert result["geometry"] is None
    assert [x["mmi_floor"] for x in result["layers"]] == [2, 10]
    assert result["layers"][0]["area_km2"] == 50
    assert footprint(tmp_path, "quake", 1, summary=True)["truncated"]
    assert footprint(tmp_path, "quake", 5, basis="unknown")["kind"] == "none"
    assert footprint(tmp_path, "other", 5, summary=True)["kind"] == "none"


def test_remote_footprint_without_local_files(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from shapely.geometry import box
    from mapmover.queries import disaster_footprints as maps

    hit = dict(event_id="quake", basis="band6", mmi_floor=6, area_km2=5.0,
               part="grid", row_group=0, row_offset=0)
    pq.write_table(pa.Table.from_pylist([hit]), tmp_path / "event_lookup.parquet")
    pq.write_table(pa.Table.from_pylist([dict(hit, geometry=box(0,0,1,1).wkb)]), tmp_path / "grid.parquet")
    monkeypatch.setattr(maps, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(maps, "path_to_uri", lambda path: str(tmp_path / path.name))
    virtual = tmp_path / "uncached"
    assert maps.footprint(virtual, "quake", 1, summary=True)["layers"][0]["mmi_floor"] == 6
    assert maps.footprint(virtual, "quake", 1, basis="band6")["kind"] == "footprint"
    assert maps.footprint(virtual, "other", 1, summary=True)["kind"] == "none"
