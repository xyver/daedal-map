import asyncio
import json

import pytest
from starlette.requests import Request
from types import SimpleNamespace

from contracts.mcp_data_contract import normalize_data_tool_error
from mapmover import dataset_query_service as service
from mapmover.runtime import reference_graph
from mapmover.runtime.usa_query_context import county_alternatives, non_admin_areas, cejst_warning


def test_geography_shape():
    areas = ["USA-ZCTA-33139", "USA-AIANNH-2430", "USA-CBSA-14500", "USA-CO-PLACE-12345",
             "USA-SDUNI-0802490"]
    assert non_admin_areas(["USA", "USA-CO", "USA-CO-013", "USA-CO-013-000100", *areas]) == areas


def test_bidirectional_county_overlap(monkeypatch):
    area = "USA-ZCTA-33139"
    monkeypatch.setattr(reference_graph, "relationships_for_loc_id", lambda *a, **kw: [
        dict(source_loc_id="USA-FL-086", target_loc_id=area, relationship_type="spatial_overlap",
             target_area_share=1, source_area_share=.002, relationship_vintage="2020@2026")])
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [{"loc_id": ids[0], "name": "Miami-Dade County"}])
    result = county_alternatives(area)
    assert result["overlapping_counties"][0]["share_of_requested_area"] == 1
    assert "Miami-Dade County" in result["message"]
    assert result["next_step"]["arguments"] == {"loc_id": area, "connection_family": "admin_2"}


@pytest.mark.parametrize("area", ["USA-ZCTA-33139", "USA-AIANNH-2430", "USA-CBSA-14500", "USA-CO-PLACE-12345"])
def test_reject_unsupported_census_areas(monkeypatch, area):
    monkeypatch.setattr(reference_graph, "relationships_for_loc_id", lambda *a, **kw: [])
    req = Request(dict(type="http", method="POST", path="/mcp", headers=[], query_string=b""))
    run = service._DatasetQueryRun(req, {"filters":{"region_ids":[area]}})
    run.spec = SimpleNamespace(pack_id="usa_census", source_id="usa_census_acs5_tract_summary")
    run.log_event = lambda **kw: None
    response = asyncio.run(run.check_us_area())
    assert response.status_code == 400
    result = normalize_data_tool_error("get_data", json.loads(response.body), status_code=400)
    assert result["error"]["code"] == "location_not_supported"
    assert result["next_step"]["arguments"]["loc_id"] == area
    assert not result["error"]["details"].get("overlapping_counties")


@pytest.mark.parametrize("source", ["cejst_classification", "cejst_burdens"])
def test_cejst_edition(source):
    assert cejst_warning(source)["tract_vintage"] == 2010
    assert cejst_warning(source)["official"]
    assert cejst_warning(source + "_2020")["official"] is False
    assert "not official CEQ" in cejst_warning(source + "_2020")["message"]
