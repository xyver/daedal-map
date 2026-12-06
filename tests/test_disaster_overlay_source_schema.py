"""Published disaster event schemas must still render in Explore overlays."""

import asyncio
from unittest.mock import patch

import msgpack
import pandas as pd
import pytest

from mapmover.queries import disaster_observations
from mapmover.queries.disaster_paths import volcano_vei_column
from mapmover.routes.disasters import earthquakes, tsunamis, volcanoes


def _event_file(tmp_path, **columns):
    path = tmp_path / "events.parquet"
    pd.DataFrame(columns).to_parquet(path, index=False)
    return path


def _features(response):
    assert response.status_code == 200
    return msgpack.unpackb(response.body, raw=False)["features"]


def test_published_earthquake_event_renders_from_source_coordinates(tmp_path):
    path = _event_file(
        tmp_path, event_id=["usgs_comcat:ak02310e16fm"], source_event_id=["ak02310e16fm"],
        source_id=["usgs_comcat"], year=[2023],
        timestamp=[pd.Timestamp("2023-05-01T00:00:00Z")],
        source_lat=[38.0], source_lon=[-120.0], magnitude=[6.1],
    )
    with (patch.object(earthquakes, "_earthquake_events_path", return_value=path),
          patch.object(disaster_observations, "_earthquake_events_path", return_value=path),
          patch.object(earthquakes, "cache_get", return_value=None),
          patch.object(earthquakes, "cache_set")):
        features = _features(asyncio.run(earthquakes.get_earthquakes_geojson(year=2023, min_magnitude=5.5)))
    assert len(features) == 1
    assert features[0]["geometry"]["coordinates"] == [-120.0, 38.0]
    assert features[0]["properties"]["latitude"] == 38.0
    assert features[0]["properties"]["source_event_id"] == "ak02310e16fm"


def test_published_tsunami_event_renders_from_source_coordinates(tmp_path):
    path = _event_file(
        tmp_path, event_id=["noaa_ncei_hazel:5871"], source_event_id=["5871"],
        source_id=["noaa_ncei_hazel"], year=[2023],
        timestamp=[pd.Timestamp("2023-05-01T00:00:00Z")],
        source_lat=[39.0], source_lon=[-121.0],
    )
    with (patch.object(tsunamis, "_tsunami_file", return_value=path),
          patch.object(tsunamis, "get_default_min_year", return_value=1900)):
        features = _features(asyncio.run(tsunamis.get_tsunamis_geojson(year=2023)))
    assert len(features) == 1
    assert features[0]["geometry"]["coordinates"] == [-121.0, 39.0]
    assert features[0]["properties"]["latitude"] == 39.0
    assert features[0]["properties"]["source_event_id"] == "5871"


@pytest.mark.parametrize("vei_field", ["vei_max", "VEI"])
def test_published_volcano_event_renders_and_filters_vei(tmp_path, vei_field):
    path = _event_file(
        tmp_path, event_id=["vol-strong", "vol-weak"], source_event_id=["22499", "22500"],
        source_id=["volcanoes_events"] * 2, volcano_number=["257030", "257030"], year=[2023, 2023],
        timestamp=[pd.Timestamp("2023-05-01T00:00:00Z")] * 2,
        source_lat=[40.0, 41.0], source_lon=[-122.0, -123.0],
        **{vei_field: [4, 1]},
    )
    assert volcano_vei_column(path) == vei_field
    with patch.object(volcanoes, "_eruption_events_path", return_value=path):
        features = _features(asyncio.run(volcanoes.get_eruptions_geojson(year=2023, min_vei=3)))
    assert len(features) == 1
    assert features[0]["geometry"]["coordinates"] == [-122.0, 40.0]
    assert features[0]["properties"]["VEI"] == 4
    assert features[0]["properties"]["volcano_number"] == "257030"
    assert features[0]["properties"]["source_event_id"] == "22499"
