"""Selected release companion semantics for disaster get_event and get_data."""
import json

import pandas as pd
import pytest

from mapmover import api_query_runtime as api
from mapmover.runtime import event_payload_service as detail


def write(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(records).to_parquet(path, index=False)
    return path


def select(monkeypatch, root, pack, sid, **fields):
    events = write(root / "data/sources" / sid / "events.parquet",
                   [dict(event_id="e", year=2023, **fields)])
    c = dict(pack_id=pack, source_id=sid, parquet_path=events)
    monkeypatch.setattr(detail, "_get_exact_event_candidates", lambda *a, **kw: [c])
    return lambda **kw: detail.get_event_payload("e", pack_id=pack, source_id=sid, **kw)


@pytest.mark.parametrize("source_id", ["tsunamis_events", None])
def test_event_path_is_resolved_once(tmp_path, monkeypatch, source_id):
    path = write(tmp_path / "data/sources/tsunamis_events/events.parquet",
                 [dict(event_id="e", year=2023)])
    candidate = dict(pack_id="tsunamis", source_id="tsunamis_events")
    monkeypatch.setattr(detail, "_get_exact_event_candidates", lambda *a, **kw: [candidate])
    calls = []

    def resolve(selected):
        calls.append(selected)
        return path, {}

    monkeypatch.setattr(detail, "_resolve_exact_event_parquet_for_candidate", resolve)
    result = detail.get_event_payload("e", pack_id="tsunamis", source_id=source_id)
    assert result["event_id"] == "e"
    assert calls == [candidate]
    assert "parquet_path" not in candidate


def test_selected_storm_positions_and_crossing(tmp_path, monkeypatch):
    fetch = select(monkeypatch, tmp_path, "hurricanes", "hurricanes", source_lat=2., source_lon=179.)
    write(tmp_path / "data/packs/hurricanes/data/sources/ibtracs_v04r01/positions.parquet", [
        dict(event_id="e", position_order=n, position_id=str(n), canonical_storm=n!=0,
             source_lat=float(2*n), source_lon=lon, usa_r34_ne_nm=25, wind_source="agency")
        for n,lon in [(2,-179.),(0,100.),(1,179.)]])
    result = fetch(include=["observations","geometry"])
    assert [r["frame_id"] for r in result["observations"]["rows"]] == ["1","2"]
    assert result["observations"]["rows"][0]["r34_ne"] == 25
    assert result["geometry"]["geometry"] == {"type":"MultiLineString",
        "coordinates":[[[179.,2.],[180.,3.]],[[-180.,3.],[-179.,4.]]]}
    small = fetch(include=["geometry"],limit=1)["geometry"]
    assert small["truncated"] and small["geometry"]["type"] == "Point"
    assert detail._track_geometry([[-179.,4.],[179.,2.]])["coordinates"][0][-1] == [-180.,3.]


def test_noaa_counties_and_episodes_use_their_own_source(tmp_path, monkeypatch):
    sid = "noaa_storm_events_floods"
    fetch = select(monkeypatch,tmp_path,"floods",sid,episode_id="1",source_lat=34.,source_lon=-81.)
    source = tmp_path/"data/sources"/sid/"events.parquet"
    real = write(tmp_path/"data/packs/floods/data/sources/ncei_storm_flood/event_areas.parquet",
        [dict(event_id="e",affected_loc_id="USA-SC",impact_type="source_state_fallback",
              area_binding_method="source_state_fallback_county_unresolved")])
    write(tmp_path/"data/packs/floods/data/locations/event_areas.parquet",
          [dict(event_id="e",affected_loc_id="AUS")])
    assert api.release_affected_area_path(source,"floods")==real
    result = fetch(include=["observations","geometry","affected_places"])
    assert result["available"]["observations"]
    assert result["observations"]["kind"]=="episode_members"
    assert result["geometry"]["geometry"]["coordinates"]==[-81.,34.]
    area,=result["affected_places"]["places"]
    assert area["affected_loc_id"]=="USA-SC" and area["area_binding_method"].endswith("unresolved")


def test_no_cross_release_seismic_associations(tmp_path,monkeypatch):
    fetch = select(monkeypatch,tmp_path,"earthquakes","earthquakes_events",
                   source_lat=0.,source_lon=0.,reported_deaths=0,shakemap_atlas_event_id="a")
    monkeypatch.setattr(detail,"load_earthquake_aftershock_rows",lambda *a,**kw:pytest.fail("legacy read"))
    result=fetch(include=["observations","geometry"])
    assert not result["available"]["observations"]
    assert result["event"]["reported_deaths"]==0
    assert result["geometry"]["geometry"]["coordinates"]==[0.,0.]
    assert "observations" not in fetch()["next_steps"]


def test_tornado_source_rows_do_not_become_an_outbreak(tmp_path,monkeypatch):
    fetch=select(monkeypatch,tmp_path,"tornadoes","tornadoes",
                 source_lat=30.,source_lon=-88.,source_end_lat=30.,source_end_lon=-88.)
    write(tmp_path/"data/packs/tornadoes/data/sources/spc_physical_tornado/source_segments.parquet",
          [dict(event_id="e",source_all_row_number=i,source_state="MS") for i in (2,1)])
    payload=fetch(include=["geometry","observations"],limit=1)
    assert payload["geometry"]["kind"]=="point"
    obs=payload["observations"]
    assert obs["kind"]=="track_source_rows" and obs["truncated"]
    assert obs["rows"][0]["source_all_row_number"]==1


def test_eruption_exposure_preserves_basis_and_uncertainty(tmp_path,monkeypatch):
    fetch=select(monkeypatch,tmp_path,"volcanoes","volcanoes_events",
                 source_lat=1.,source_lon=2.,vei_max=3,native_start_year_uncertainty=15)
    write(tmp_path/"data/packs/volcanoes/data/locations/event_areas.parquet",
        [dict(event_id="e",affected_loc_id="IDN",model_basis="screening",radius_km=10)])
    result=fetch(include=["affected_places","geometry"])
    assert result["event"]["native_start_year_uncertainty"]==15
    assert result["event"]["vei_max"]==3
    assert result["affected_places"]["places"][0]["model_basis"]=="screening"
    json.dumps(result,allow_nan=False)
