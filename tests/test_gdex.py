import asyncio
from types import SimpleNamespace

import pytest

from mapmover.runtime import gdex as g
from mapmover.dataset_query_service import execute_query_dataset_payload


def test_non_temporal_manifests_can_omit_year(monkeypatch):
    pin = "a"*64
    geos = [{"scope": "GLOBAL"}, {"scope": "MARINE"}] + [
        {"scope": "USA", "source_year": y} for y in (2010, 2020, 2026)]
    for geo in geos:
        geo["release"] = "fixture"
    bridge = dict(bindings={"0.25deg-centered": {"grid_sha256": pin}}, geometries=geos,
                  coverage=dict(partitions=[dict(g, source_year=g.get("source_year"), grid_sha256=pin,
                                                 output_sha256=pin) for g in geos]))
    documents = iter([dict(pack_id=g.PACK, dataset="d633001", source_sha256=pin, shared_sha256=pin),
                      [dict(year=2020, grid=pin)], bridge])
    monkeypatch.setattr(g, "document", lambda *args: next(documents))
    _, _, normalized = g.selection("test", 0)
    assert [geo["source_year"] for geo in normalized] == [None, None, 2010, 2020, 2026]


def sample():
    return """VAR_2T.VAR_2T[1][1][2]
[0][0], 273.15, 293.15
VAR_2T.time[1]
1051896
VAR_2T.latitude[1]
0.0
VAR_2T.longitude[2]
0.0, 0.25
"""


@pytest.fixture
def mock_source(monkeypatch):
    monkeypatch.setattr(g, "active", lambda: ([2020], {("USA", 2010): "pin"},
                                             [dict(scope="USA", source_year=2010, version="1.4.4")]))
    monkeypatch.setattr(g, "weights", lambda pin, loc: {(360, 0): .75, (360, 1): .25})
    monkeypatch.setattr(g, "fetch", g.lru_cache()(lambda url: sample()))
    return dict(pack_id=g.PACK, filters=dict(region_ids=["USA-CO-013"], boundary_year=2010,
                                             time={"value": "2020-01"}))


def test_month(mock_source):
    from contracts.mcp_surface import _data_filters_schema

    assert _data_filters_schema()["properties"]["boundary_year"]["type"] == "integer"
    other = dict(mock_source, pack_id="nasa_power_meteorology")
    assert asyncio.run(execute_query_dataset_payload(SimpleNamespace(), other)).status_code == 400
    page = g.crosswalk("USA-CO-013", 2010, 0, 1)
    assert page["cells"][0]["area_weight"] == .75
    assert "boundary_year=2010" in page["next_url"] and "offset=1" in page["next_url"]
    result = g.query(mock_source)
    assert result["rows"][0][g.METRIC] == pytest.approx(5)
    assert result["provenance"]["geometry"]["source_year"] == 2010
    assert result["rows"][0]["valid_area_fraction"][g.METRIC] == 1
    response = asyncio.run(execute_query_dataset_payload(SimpleNamespace(), mock_source))
    assert response.status_code == 200


def test_single_cell_warning_is_specific_to_returned_places(mock_source, monkeypatch):
    mock_source["filters"]["region_ids"].append("USA-CO-014")
    monkeypatch.setattr(g, "weights_many", lambda pin, places: {
        "USA-CO-013": {(360, 0): .75, (360, 1): .25}, "USA-CO-014": {(360, 0): 1}})
    monkeypatch.setattr(g, "fetch", lambda url: sample())
    first = g.query(dict(mock_source, limit=1))
    assert not any(w["code"] == "single_grid_cell" for w in first.get("warnings", []))
    second = g.query(dict(mock_source, limit=1, offset=1))
    warning, = [w for w in second["warnings"] if w["code"] == "single_grid_cell"]
    assert warning["region_ids"] == ["USA-CO-014"]
    assert second["rows"][0]["valid_area_fraction"][g.METRIC] == 1


def test_archive_remains_addressable_when_grouped(mock_source):
    from mapmover.data_loading import discovery_catalog
    from mapmover.routes.mcp import _filter_catalog_payload_for_facade

    base = {"packs": [{"pack_id": g.ARCHIVE}], "sources": []}
    assert discovery_catalog(base) is base
    full = g.add_remote_catalog(base)
    for facade in (None, "free", "data"):
        view = _filter_catalog_payload_for_facade(full, facade)
        assert [row["pack_id"] for row in view["packs"]] == [g.PACK]
        assert view["packs"][0]["remote_access"]["archive"]["arguments"]["pack_id"] == g.ARCHIVE
    assert len(full["packs"]) == 2
    assert _filter_catalog_payload_for_facade(full, g.ARCHIVE)["packs"] == base["packs"]


@pytest.mark.parametrize("change", [{"boundary_year": 2011}, {"time": {"value": "2020-13"}},
                                    {"time": {"value": 1939}}, {"region_ids": []}])
def test_invalid(mock_source, change):
    mock_source["filters"].update(change)
    with pytest.raises(ValueError):
        g.query(mock_source)


@pytest.mark.parametrize("grain", ["hourly", "daily", "monthly"])
def test_provider_guide_without_fetch(mock_source, monkeypatch, grain):
    from mapmover.routes.mcp import _get_data_input_error
    mock_source["filters"]["time"] = {"value": 2024, "granularity": grain}
    mock_source["metrics"] = [g.METRIC]
    assert _get_data_input_error(mock_source) is None
    monkeypatch.setattr(g, "fetch", lambda url: pytest.fail("unexpected provider fetch"))
    result = g.query(mock_source)
    assert result["query_mode"] == "remote_handoff" and result["rows"] == []
    assert result["next_step"]["url"] == g.PROVIDER_GUIDES[grain]["url"]
    assert ("2020 through 2020" if grain == "monthly" else "monthly data only") in result["guidance"]["message"]


def test_weekly_is_not_an_era5_product(mock_source):
    mock_source["filters"]["time"]["granularity"] = "weekly"
    with pytest.raises(ValueError, match="monthly"):
        g.query(mock_source)
    assert "weekly" not in g.PROVIDER_GUIDES


def test_limited_tile_returns_retry_without_partial_average(mock_source, monkeypatch):
    from contracts.mcp_data_contract import normalize_data_tool_error
    import json

    def limited(url):
        raise g.RateLimited(42)

    monkeypatch.setattr(g, "fetch", limited)
    response = asyncio.run(execute_query_dataset_payload(SimpleNamespace(), mock_source))
    assert response.status_code == 503 and response.headers["Retry-After"] == "42"
    error = normalize_data_tool_error("get_data", json.loads(response.body), status_code=503)
    assert error["next_step"] == {"action": "retry_source_query", "retry_after_seconds": 42}
    assert not error.get("rows")


def test_decode():
    def decode(text):
        return list(g.decode(text, 2020, [1], (360, 360, 0, 1)))
    assert len(decode(sample().replace("293.15", "9.999E20"))) == 1
    for text in [sample().replace("1051896", "0"), sample().replace("0.25", "0.5"),
                 sample().replace("293.15", "nan"), sample().replace("[0][0]", "[0][1]")]:
        with pytest.raises(g.Unavailable):
            decode(text)


def test_seam_and_limit(monkeypatch, mock_source):
    monkeypatch.setattr(g, "BUDGET", g.Budget(20_000, 1, 20_000))
    monkeypatch.setattr(g, "weights", lambda *args: {(0, 0): .5, (720, 500): .5})
    result = g.query(mock_source)
    assert result["query_mode"] == "remote_handoff" and not result["rows"]
    catalog = g.add_remote_catalog({"packs": [], "sources": []})
    assert g.add_remote_catalog(catalog) == catalog


def test_marine_index_uses_catalog_family(monkeypatch):
    geos = [{"scope": "MARINE", "source_year": None, "version": "1.2.0"}]
    monkeypatch.setattr(g, "active", lambda: ([2020], {}, geos))
    catalog = g.add_remote_catalog({"packs": [], "sources": []})
    marine = catalog["packs"][0]["geographic_coverage"]["indexed_spines"][0]
    assert marine["family_id"] == "water_body"
    assert marine["admin_levels"] == list(range(6))


def test_era5_sources_and_source_specific_guidance(mock_source):
    from contracts.mcp_discovery import mcp_full_pack_detail, mcp_pack_metric_detail
    catalog = g.add_remote_catalog({"packs": [], "sources": []})
    pack, = catalog["packs"]
    assert g.METRIC in pack["description"] and g.SOURCE in pack["description"]
    assert "default to the latest indexed edition" in " ".join(pack["quick_start"]["important_rules"])
    detail = dict(pack, sources=catalog["sources"])
    info = mcp_full_pack_detail(detail, catalog="data")
    assert (info["source_count"], info["metric_count"]) == (7, 17)
    assert len({s["grid_resolution"] for s in info["sources"]}) == 1
    selection = mcp_pack_metric_detail(detail, metric_ids=["wind_speed_10m_ms", "cloud_cover_pct"])
    assert [c["arguments"]["source_id"] for c in selection["source_queries"]] == [
        g.PACK + "_wind", g.PACK + "_atmosphere"]
    wrong = dict(mock_source, metrics=["wind_speed_10m_ms", "cloud_cover_pct"])
    with pytest.raises(ValueError):
        g.query(wrong)
    with pytest.raises(ValueError):
        g.query(dict(mock_source, source_id=g.SOURCE, metrics=["wind_speed_10m_ms"]))
    result = g.query(dict(mock_source, metrics=["wind_speed_10m_ms"],
                          filters=dict(mock_source["filters"], time={"value":2020, "granularity":"daily"})))
    assert "wind" in result["guidance"]["message"].lower()
    assert result["source_id"] == g.PACK + "_wind"


def test_era5_multi_variable_units_masks_and_limits(mock_source, monkeypatch):
    urls = []
    @g.lru_cache()
    def fetch(url):
        urls.append(url)
        if "235_055_mtpr" in url:
            return sample().replace("VAR_2T", "MTPR").replace("273.15, 293.15", "0.0001, 9.999E20")
        return sample().replace("VAR_2T", "MSR").replace("273.15, 293.15", "0, 0.0001")
    monkeypatch.setattr(g, "fetch", fetch)
    request = dict(mock_source, metrics=["precipitation_mm_day", "snowfall_mm_day"])
    result = g.query(request)
    assert len(urls) == 2 and all("fc.sfc.meanflux" in url for url in urls)
    assert result["guidance"]["action"] == "use_rows"
    assert result["provenance"]["upstream_values"] == 4
    row, = result["rows"]
    assert row["precipitation_mm_day"] == pytest.approx(8.64)
    assert row["snowfall_mm_day"] == pytest.approx(2.16)
    assert row["valid_area_fraction"] == {"precipitation_mm_day":.75, "snowfall_mm_day":1}
    monkeypatch.setattr(g, "BUDGET", g.Budget(20_000,1,20_000))
    result = g.query(request)
    assert result["query_mode"] == "remote_handoff" and len(result["next_step"]["files"]) == 2
    assert "No observations retrieved" in result["guidance"]["message"]
    assert "next_step.files" in result["guidance"]["message"]
    assert len(urls) == 2


def test_other_fields_reject_wrong_variable_and_check_sign():
    _, fields = g.select({"metrics":["evaporation_mm_day"]})
    field = fields["evaporation_mm_day"]
    assert -.0001 * field.scale == pytest.approx(8.64)
    with pytest.raises(g.Unavailable):
        list(g.decode(sample(), 2020, [1], (360,360,0,1), field))


def test_colorado_monthly_paging(mock_source, monkeypatch):
    import json

    mock_source.update(limit=2, filters=dict(region_ids=["USA-CO"], boundary_year=2010, time={"value": 2020}))
    monkeypatch.setattr(g, "decode", lambda body, year, months, box, field:
                        ((month, 360, col, 273.15+month) for month in months for col in (0, 1)))
    for offset in (0, 2, 10, 12):
        response = asyncio.run(execute_query_dataset_payload(SimpleNamespace(), dict(mock_source, offset=offset)))
        result = json.loads(response.body)
        assert response.status_code == 200
        assert [r["time"] for r in result["rows"]] == [f"2020-{m:02}" for m in range(offset+1, min(offset+3, 13))]
        assert result["offset"] == offset and result["total_rows"] == 12
        assert result["next_offset"] == (offset+2 if offset < 10 else None)
        assert result["truncated"] == (offset < 10)
    mock_source["filters"]["time"]["granularity"] = "yearly"
    annual_request = g.query(mock_source)
    assert annual_request["total_rows"] == 12 and annual_request["warnings"][0]["code"] == "monthly_rows"
    for invalid in (-1, True, 1.5, "2", 10001):
        with pytest.raises(ValueError, match="offset"):
            g.query(dict(mock_source, offset=invalid))


def test_global_alias_preflight_and_strict_edition(monkeypatch, mock_source):
    monkeypatch.setattr(g, "weights", lambda *_: {})
    monkeypatch.setattr(g, "administrative_loc_id_aliases", lambda ids: {"CAN-ON":"CAN-G1"})
    monkeypatch.setattr(g, "weights_many", lambda pin, ids: {"CAN-G1": {(360,0):1.0}})
    with pytest.raises(ValueError, match="No indexed boundary"):
        g.query(mock_source, plan_only=True)
    monkeypatch.setattr(g, "binding", lambda *args: ([2020], "pin", dict(scope="GLOBAL",source_year=None,version="1.3.0")))
    request = dict(filters=dict(region_ids=["CAN-ON"], time=dict(value="2020-01")))
    result = g.query(request, plan_only=True)
    assert result["query_mode"] == "remote_fetch" and result["region_id_bindings"] == {"CAN-ON":"CAN-G1"}
    assert g.crosswalk("CAN-ON",None,0,1)["indexed_loc_id"] == "CAN-G1"
    assert g.fetch.cache_info().misses == 0


def test_era5_discovery_and_handoff_paging(mock_source):
    pack, = g.add_remote_catalog(dict(packs=[], sources=[]))["packs"]
    assert pack["bridge_type"] == "remote_data" and pack["delivery"] == "remote"
    assert pack["remote_access"]["limits"]["max_values"] == g.BUDGET.total
    assert pack["remote_access"]["limits"]["max_months"] == 12
    assert len(pack["metric_ids"]) == 17 and not pack["downloadable_available"]
    mock_source["filters"]["time"]["granularity"] = "daily"
    result = g.query(mock_source)
    assert result["guidance"]["example_query"]["pack_id"] == g.PACK
    assert result["next_offset"] is None and result["rows"] == []
    with pytest.raises(ValueError,match="no pages"):
        g.query(dict(mock_source,offset=2))


def test_cloud_roundoff_and_soil_mask():
    for key, var, vals, expected in [
        ("cloud_cover_pct","TCC","1.00000763, 0", [1.,0.]),
        ("soil_water_0_7cm","SWVL1","-0.001, 0.4", [.4]),
    ]:
        field = g.select(dict(metrics=[key]))[1][key]
        raw = sample().replace("VAR_2T",var).replace("273.15, 293.15",vals)
        assert [x[-1] for x in g.decode(raw,2020,[1],(360,360,0,1),field)] == expected


def test_native_country_routes_use_immutable_selection(monkeypatch, tmp_path):
    from hashlib import sha256
    import json

    pin = "a" * 64
    scope_years = [("GLOBAL", None), ("MARINE", None), ("CAN", 2016), ("CAN", 2021), ("USA", 2020)]
    geos = [dict(scope=scope, source_year=year, release="selected",
                 version={"CAN": "1.5.0", "USA": "1.4.7"}.get(scope, "1.3.0"))
            for scope, year in scope_years]
    routes = {key: str(i) * 64 for i, key in enumerate(scope_years)}
    bridge = dict(bindings={"0.25deg-centered": {"grid_sha256": pin}}, geometries=geos,
                  coverage=dict(partitions=[dict(geo, grid_sha256=pin, output_sha256=routes[key])
                                            for geo, key in zip(geos, routes)]))
    def write(path, value):
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        raw = json.dumps(value).encode()
        target.write_bytes(raw)
        return sha256(raw).hexdigest()

    source_pin = write(f"{g.ROOT}/sources/temp.json", [dict(year=2020, grid=pin)])
    (tmp_path / g.ROOT / "sources/temp.json").rename(tmp_path / g.ROOT / f"sources/{source_pin}.json")
    shared_pin = write(f"{g.SHARED}/collections/{pin}/index.json", bridge)
    write(f"{g.ROOT}/index.json", dict(pack_id=g.PACK, dataset="d633001", source_sha256=source_pin,
                                      shared_sha256=shared_pin, shared_collection_sha256=pin))
    monkeypatch.setenv("GDEX_INDEX_ROOT", str(tmp_path))
    monkeypatch.setattr(g, "weights", lambda pin, loc: {(360, 0): 1.0})
    monkeypatch.setattr(g, "fetch", lambda *_: pytest.fail("Unexpected provider call"))
    assert g.binding("CAN-BC-5935")[2]["source_year"] == 2021
    assert g.binding("CAN-BC-5935-001", 2016)[1] == routes["CAN", 2016]
    assert g.binding("USA-CO-013")[2]["version"] == "1.4.7"
    assert g.binding("CAN-G1")[2]["scope"] == "GLOBAL"
    assert g.binding("MARINE-XON-MRG24018")[2]["scope"] == "MARINE"
    with pytest.raises(ValueError, match="No indexed CAN boundary_year"):
        g.binding("CAN-BC-5935", 2026)
    result = g.query({"filters": {"region_ids": ["CAN-BC-5935"], "time": {"value": "2020-01"}}},
                     plan_only=True)
    assert result["provenance"]["boundary_year"] == 2021
    assert "boundary_year=2021" in result["crosswalk_url"]
    pack = g.add_remote_catalog(dict(packs=[], sources=[]))["packs"][0]
    can = [spine for spine in pack["remote_access"]["loc_id_coverage"] if spine["scope"] == "CAN"]
    assert [spine["boundary_year"] for spine in can] == [2016, 2021]
    assert all(spine["admin_levels"] == [0, 1, 2, 3] for spine in can)


def test_stored_and_remote_era5_point_to_each_other(mock_source):
    from contracts.mcp_discovery import mcp_full_pack_detail, pack_roster_view
    stored = {"pack_id": "era5_climate_archive"}
    remote = g.add_remote_catalog({"packs": [stored], "sources": []})["packs"][-1]
    for current, other in [(remote, stored), (stored, remote)]:
        detail = pack_roster_view(mcp_full_pack_detail(current, catalog="data"), "summary")
        assert other["pack_id"] in detail["related_packs"]
        guidance = " ".join(detail["quick_start"]["start_here"])
        for phrase in (other["pack_id"], "GLOBAL Admin 0-2", "Admin 3", "0.25 degree", "daily equivalents"):
            assert phrase in guidance
    assert stored == {"pack_id": "era5_climate_archive"}
