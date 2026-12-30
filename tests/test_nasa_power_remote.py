import asyncio
import json
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import duckdb
import pytest
import requests

from contracts.mcp_discovery import compact_catalog_payload, compact_pack_detail, mcp_full_pack_detail
from contracts.mcp_data_contract import normalize_data_tool_error
from contracts.mcp_tool_help import tool_help_payload, topic_help_payload
from contracts.catalog_products import is_paid
from mapmover.api_query_commercial import pack_effective_access
from mapmover.dataset_query_service import execute_query_dataset_payload
from mapmover.mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError
from mapmover.routes.mcp import _tool_result
from mapmover.runtime import nasa_power as power


def test_cloud_collection_is_opt_in_and_uses_active_lane(monkeypatch):
    import hashlib
    monkeypatch.setattr(power, "get_data_plane_mode", lambda: "cloud")
    monkeypatch.setenv("NASA_POWER_GRID_ROOT", "must-never-be-read")
    monkeypatch.delenv("NASA_POWER_CLOUD_GRID_PIN", raising=False)
    assert power._selected_grids(PACK_ID) is None
    parts = [dict(scope="USA" if year else "GLOBAL", source_year=year,
                  release="r", grid_sha256="c"*64, output_sha256=str(i)*64)
             for i, year in enumerate([None, 2010, 2020, 2026])]
    doc = dict(schema="local_grid_collection_v1", coverage=dict(partitions=parts),
               bindings={PACK_ID: dict(grid_sha256="c"*64)},
               geometries=[dict(p, version="1.4.4" if p["source_year"] else "1.3.0") for p in parts])
    pin = hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    monkeypatch.setenv("NASA_POWER_CLOUD_GRID_PIN", pin)
    monkeypatch.setattr(power, "artifact_ref", lambda key, lane: SimpleNamespace(uri=f"s3://{lane}/{key}"))
    def index(key, lane):
        assert lane == "active" and key.endswith(f"/collections/{pin}/index.json")
        return dict(doc, bridge_sha256=pin)
    monkeypatch.setattr(power, "read_artifact_json", index)
    power._grid_files.cache_clear()
    files = power._selected_grids(PACK_ID)
    assert files["USA", 2010][0] == "s3://active/geometry/bridges/shared_grids/objects/" + "1"*64 + ".parquet"
    assert files["GLOBAL", None][1] == "1.3.0"
    power._grid_files.cache_clear()
    parts.pop()
    with pytest.raises(ValueError, match="Unexpected POWER grid selection"):
        power._selected_grids(PACK_ID)


PACK_ID = "nasa_power_imerg_precipitation"
METRIC = "IMERG_PRECTOT"
GLOBAL_SF = "USA-G166186276B43071933723331-G252423323B46695716253077"


@pytest.fixture
def payload(tmp_path, monkeypatch):
    power._fetch_cells.cache_clear()
    monkeypatch.setattr(power, "_GATE", power.ProviderGate(0))
    monkeypatch.setenv("NASA_POWER_CROSSWALK_ROOT", str(tmp_path))
    path = tmp_path / power.PACKS[PACK_ID].crosswalk
    with duckdb.connect() as db:
        db.execute("CREATE TABLE cells(loc_id VARCHAR, grid_row INTEGER, grid_col INTEGER, shape_fraction DOUBLE, admin_level INTEGER)")
        db.execute("""INSERT INTO cells VALUES
            ('USA-CA-075', 1277, 575, .75, 2), ('USA-CA-075', 1277, 576, .25, 2),
            ('BRA-G1Example', 500, 1200, .75, 1), ('BRA-G1Example', 500, 1201, .25, 1),
            ('BRA-G1Other', 500, 1201, 1, 1), ('BRA-G1Other-G2Child', 500, 1201, 1, 2)""")
        db.execute("COPY cells TO ? (FORMAT PARQUET)", [str(path)])
    return {"pack_id": PACK_ID, "metrics": [METRIC],
            "filters": {"region_ids": ["USA-CA-075"], "time": {"start": "2024-02-01", "end": "2024-02-29"}}}


def execute(payload):
    response = asyncio.run(execute_query_dataset_payload(None, payload))
    return response.status_code, json.loads(response.body)


@pytest.mark.parametrize("extent,origin", [(90, -89.95), (180, -179.95)])
def test_imerg_bounds_keep_cell_centres_and_provider_span(extent, origin):
    for width in (1, 12, 20, 21, 100):
        for first in range(0, extent * 20 - width + 1):
            last = first + width - 1
            lo, hi = power._axis({first, last}, origin, .1, extent)
            assert -extent <= lo < hi <= extent
            assert 2 <= hi - lo <= 10
            assert lo < origin + first * .1 <= origin + last * .1 < hi
            assert round((hi-lo)/.1) == max(20, width)


def test_power_rejected_request_does_not_invite_blind_retry(payload, monkeypatch):
    monkeypatch.setattr(power.requests, "get", lambda *a, **kw: SimpleNamespace(status_code=422))
    status, body = execute(payload)
    assert status == 502 and body["error"]["details"]["upstream_status"] == 422
    result = normalize_data_tool_error("get_data", body, status_code=status)
    assert result["next_step"]["action"] == "inspect_provider_query"
    assert result["next_step"]["url"].startswith(power.BASE)


def test_hosted_catalog_admits_only_manifest_bound_crosswalks(monkeypatch):
    monkeypatch.delenv("NASA_POWER_CROSSWALK_ROOT", raising=False)
    monkeypatch.setattr(power, "get_data_plane_mode", lambda: "cloud")
    crosswalk = power.PACKS[PACK_ID].crosswalk
    fingerprint = "a" * 64
    monkeypatch.setattr(power, "read_artifact_json", lambda _: {"schema_version": 1, "files": {
        crosswalk: {"sha256": fingerprint}, power.PACKS["nasa_power_meteorology"].crosswalk: {"sha256": "../unsafe"},
    }})
    monkeypatch.setattr(power, "artifact_ref", lambda path: SimpleNamespace(uri=f"s3://test/published/{path}"))
    power._published_crosswalks.cache_clear()
    try:
        packs = power.add_remote_catalog({})["packs"]
        assert [entry["pack_id"] for entry in packs] == [power.PACK]
        assert power.configured_pack(PACK_ID)[1].endswith(f"/objects/{fingerprint}/{crosswalk}")
    finally:
        power._published_crosswalks.cache_clear()


def test_temperature_discovery_only_when_meteorology_is_available(monkeypatch):
    key = "nasa_power_meteorology"
    monkeypatch.setattr(power, "configured_pack", lambda name:
                        (power.PACKS[key], "fixture.parquet", None) if name == key else None)
    monkeypatch.setattr(power, "_selected_grids", lambda name: None)
    pack, = power.add_remote_catalog({})["packs"]
    assert "nasa_power_meteorology_monthly and T2M" in pack["description"]
    assert "yearly" in pack["description"]


def test_discovery_and_remote_weighted_result(payload, monkeypatch):
    catalog = power.add_remote_catalog({"packs": [], "sources": []})
    assert [row["pack_id"] for row in catalog["packs"]] == [power.PACK]
    pack = catalog["packs"][0]
    assert "T2M" not in pack["description"]
    assert pack["remote_access"]["metrics"][METRIC]["units"] == "mm/day"
    detail = compact_pack_detail(pack)
    assert detail["source_coverage"] == {"type": "global", "geometry_type": "grid",
                                         "grid": {"latitude_step": .1, "longitude_step": .1, "unit": "degree"}}
    indexed = detail["geographic_coverage"]
    assert indexed["basis"] == "crosswalk"
    assert indexed["indexed_spines"] == [{"scope": "global", "family_id": "administrative",
                                          "admin_levels": [0, 1, 2], "geometry_release": "1.2.0"}]
    assert pack["pack_id"] == power.PACK and not is_paid(pack)
    assert not is_paid(power.legacy_detail(PACK_ID, catalog))
    access = pack_effective_access(PACK_ID)
    assert access["allow"] and not access["settlement_required"]
    detail = mcp_full_pack_detail({**pack, "sources": catalog["sources"]}, catalog="data")
    card = compact_catalog_payload(catalog)["packs"][0]
    assert card["access_label"] == detail["access_label"] == "Remote Data Bridge"
    assert "download_url" not in card
    assert "next_step.plan.requests" in detail["remote_access"]["results"]["remote_handoff"]
    binding = detail["remote_access"]["geographic_binding"]
    assert "published one-to-one administrative ID alias" in binding["indexed_boundary"]
    assert "independently of measured overlap percentages" in binding["identity_alias"]
    assert "region_id_bindings" in binding["result_field"]
    assert detail["next_step"]["arguments"]["filters"] == {
        "region_ids": ["AND"], "time": {"value": 2024, "granularity": "yearly"},
    }
    assert detail["next_step"]["arguments"]["source_id"] == PACK_ID + "_monthly"
    assert detail["sources"][0]["sortable_fields"] == []
    assert "download_url" not in detail
    assert detail["build_published_at"] == "2026-12-10"
    data_help = topic_help_payload("data", question="How do remote packs work?")
    assert "remote_handoff" in data_help["remote_packs"]["direct_fetch"]
    assert "region_id_bindings" in data_help["remote_packs"]["geographic_binding"]
    help_result = tool_help_payload("get_data", tool_definition={}, available_on_facades=["free"])
    assert "region_id_bindings" in help_result["important_output_fields"]
    assert topic_help_payload("geometry")["help_topic"] == "geometry"

    def provider(url, **kwargs):
        params = parse_qs(urlparse(url).query)
        assert params["time-standard"] == ["UTC"]
        assert params["parameters"] == [METRIC]
        features = []
        for lon, value in [(-122.45, 4.0), (-122.35, 12.0), (-122.25, 500.0)]:
            features.append({"geometry": {"coordinates": [lon, 37.75]},
                             "properties": {"parameter": {METRIC: {"202402": value, "202403": 20}}}})
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"features": features, "header": {"sources": ["IMERG"]}}).encode()
        return response

    monkeypatch.setattr(power.requests, "get", provider)
    status, body = execute(payload)
    assert status == 200 and body["query_mode"] == "remote_fetch"
    assert body["access_label"] == "Remote Data Bridge" and body["guidance"]["action"] == "use_rows"
    assert body["crosswalks"]["USA-CA-075"].endswith("crosswalk?loc_id=USA-CA-075")
    assert len(body["provenance"]["source_requests"]) == 1
    assert "source_request" not in body["provenance"]
    assert body["rows"] == [{"loc_id": "USA-CA-075", "time": "2024-02", METRIC: 6.0,
                             "timestamp": "2024-02-01",
                             "valid_area_fraction": {METRIC: 1.0}}]


@pytest.mark.parametrize("year,missing,expected", [(2024, False, 2196), (2023, False, 2190), (2024, True, None)])
def test_annual_precipitation_requires_all_months_and_cells(payload, monkeypatch, year, missing, expected):
    payload["filters"]["time"] = {"value": year, "granularity": "yearly"}
    def upstream(plan, pack, cells):
        values = {}
        for cell in cells:
            series = {f"{year}{month:02}": (4 if cell[1] == 575 else 12) for month in range(1, 13)}
            series[f"{year}13"] = 5.9
            if missing and cell[1] == 576:
                series[f"{year}02"] = -999
            values[cell] = {METRIC: series}
        return values, -999, {"IMERG"}, {}
    monkeypatch.setattr(power, "_fetch", upstream)
    status, body = execute(payload)
    assert status == 200
    row = body["rows"][0]
    assert row[METRIC] == pytest.approx(5.9)
    assert row["precipitation_total_mm"][METRIC] == expected


def test_multipart_fetch_merges_cells_and_reports_missing_months(payload, monkeypatch):
    payload["filters"]["time"]["end"] = "2024-03-31"
    plans = [{"url": f"https://example.test/{index}", "estimated_values": 100} for index in range(2)]
    monkeypatch.setattr(power, "_requests", lambda *args: plans)

    def upstream(plan, pack, cells):
        index = plans.index(plan)
        return {(1277, 575 + index): {METRIC: {"202402": 4 + 8 * index, "202403": -999}}}, -999, {"IMERG"}, {}

    monkeypatch.setattr(power, "_fetch", upstream)
    status, body = execute(payload)
    assert status == 200 and body["query_mode"] == "remote_fetch"
    assert [row[METRIC] for row in body["rows"]] == [6.0]
    assert body["provenance"]["source_requests"] == [plan["url"] for plan in plans]
    assert body["warnings"][0]["code"] == "partial_temporal_coverage"
    assert body["warnings"][0]["coverage"] == [
        {"loc_id": "USA-CA-075", "metric": METRIC, "requested_periods": 2, "periods_with_values": 1}
    ]


def test_single_cell_warning_preserves_partial_coverage(payload, monkeypatch):
    payload["filters"]["time"] = {"value": 2024}
    monkeypatch.setattr(power, "_read_weights", lambda *args, **kwargs: (
        {"USA-CA-075": {(1277, 575): 1}}, {"USA-CA-075": "USA-CA-075"}))
    monkeypatch.setattr(power, "_fetch", lambda plan, pack, cells: (
        {cell: {METRIC: {"202402": 3.0}} for cell in cells}, -999, [], {}))
    status, body = execute(payload)
    assert status == 200 and body["provenance"]["cells_by_place"] == {"USA-CA-075": 1}
    assert {w["code"] for w in body["warnings"]} == {"partial_temporal_coverage", "single_grid_cell"}


def test_crosswalk_paginates_area_weights(payload):
    config = power.configured_pack(PACK_ID)
    first = power.crosswalk_page(PACK_ID, config, "USA-CA-075", 0, 1)
    second = power.crosswalk_page(PACK_ID, config, "USA-CA-075", 1, 1)
    assert [cell["area_weight"] for page in (first, second) for cell in page["cells"]] == [.75, .25]
    assert first["cells"][0]["grid_col"] == 575 and second["cells"][0]["grid_col"] == 576


@pytest.mark.parametrize(("requested", "indexed"), [("USA-CA-075", GLOBAL_SF), (GLOBAL_SF, "USA-CA-075")])
def test_query_and_crosswalk_translate_either_way(payload, tmp_path, monkeypatch, requested, indexed):
    path = tmp_path / power.PACKS[PACK_ID].crosswalk
    if indexed == GLOBAL_SF:
        with duckdb.connect() as db:
            db.execute("CREATE TABLE cells AS SELECT * REPLACE (? AS loc_id) FROM read_parquet(?) "
                       "WHERE loc_id = 'USA-CA-075'", [indexed, str(path)])
            db.execute("COPY cells TO ? (FORMAT PARQUET)", [str(path)])
    calls = []

    def lookup(ids):
        calls.append(ids)
        return {requested: indexed}

    monkeypatch.setattr(power, "administrative_loc_id_aliases", lookup)
    monkeypatch.setattr(power, "_fetch", lambda *args: (
        {(1277, 575): {METRIC: {"202402": 4}}, (1277, 576): {METRIC: {"202402": 12}}},
        -999, ["IMERG"], {},
    ))
    payload["filters"]["region_ids"] = [requested]
    status, body = execute(payload)
    assert status == 200
    assert body["rows"][0]["loc_id"] == requested and body["rows"][0][METRIC] == 6.0
    assert body["region_id_bindings"] == {requested: indexed}
    config = power.configured_pack(PACK_ID)
    crosswalk = power.crosswalk_page(PACK_ID, config, requested, 1, 1)
    assert crosswalk["loc_id"] == requested and crosswalk["indexed_loc_id"] == indexed
    assert [cell["area_weight"] for cell in crosswalk["cells"]] == [0.25]
    assert calls == [[requested], [requested]]


def test_admin1_listing_uses_distinct_indexed_ids_and_names(payload, monkeypatch):
    monkeypatch.setattr("mapmover.runtime.reference_graph.identities",
                        lambda ids: [{"loc_id": loc_id, "name": "Example Region"} for loc_id in ids])
    config = power.configured_pack(PACK_ID)
    first = power.indexed_admin1_page(PACK_ID, config, "BRA", 0, 1)
    second = power.indexed_admin1_page(PACK_ID, config, "BRA", 1, 1)
    assert first["regions"] == [{"loc_id": "BRA-G1Example", "name": "Example Region"}]
    assert "offset=1" in first["next_url"]
    assert first["next_tool"] == {"tool": "get_pack", "arguments": {
        "pack_id": PACK_ID, "search": "admin1:BRA:1:1",
    }}
    assert second["regions"] == [{"loc_id": "BRA-G1Other", "name": "Example Region"}]
    assert second["next_url"] is None
    assert second["next_tool"] is None


def test_oversized_query_hands_off_without_provider_access(payload, monkeypatch):
    payload["filters"]["time"] = {"start": 2020, "end": 2024}
    monkeypatch.setattr(power.requests, "get", lambda *args, **kwargs: pytest.fail("handoff called NASA"))
    status, body = execute(payload)
    assert status == 200 and body["query_mode"] == "remote_handoff"
    assert body["rows"] == []
    assert body["guidance"]["action"] == "run_source_queries_or_narrow_request"
    assert "No observations retrieved" in body["guidance"]["message"]
    assert "next_step.plan.requests" in body["guidance"]["message"]
    assert body["next_step"]["plan"]["result_grain"] == "grid_cell"
    assert body["next_step"]["plan"]["requests"][0]["estimated_values"] == 26_000
    assert body["next_step"]["plan"]["reason"] == "value_limit"
    assert body["next_step"]["plan"]["exceeded_limits"] == ["value_limit"]
    assert "crosswalk?loc_id=USA-CA-075" in body["next_step"]["plan"]["crosswalks"]["USA-CA-075"]
    assert "a range covering fewer calendar years" in body["guidance"]["message"]
    assert body["guidance"]["example_query"]["filters"] == {
        "region_ids": ["USA-CA-075"], "time": {"value": 2020, "granularity": "monthly"}}
    assert "fewer metrics" not in body["guidance"]["message"]


def test_minimal_country_handoff_links_indexed_admin1(payload, monkeypatch):
    payload["filters"] = {"region_ids": ["BRA"], "time": {"start": 2023, "end": 2023, "granularity": "yearly"}}
    monkeypatch.setattr(power, "_read_weights", lambda *args: ({"BRA": {(1277, 575): 1}}, {"BRA": "BRA"}))
    monkeypatch.setattr(power, "_requests", lambda *args: [{"url": power.BASE, "estimated_values": 2_000}] * 7)
    status, body = execute(payload)
    assert status == 200 and body["query_mode"] == "remote_handoff"
    assert "even for one metric and one year" in body["guidance"]["message"]
    assert "still" not in body["guidance"]["message"]
    assert body["next_step"]["plan"]["admin1_url"].endswith("/admin1?country=BRA")
    assert body["next_step"]["plan"]["admin1_tool"] == {"tool": "get_pack", "arguments": {
        "pack_id": PACK_ID, "search": "admin1:BRA",
    }}
    assert body["next_step"]["plan"]["reason"] == "value_limit"
    assert body["next_step"]["plan"]["exceeded_limits"] == ["request_limit", "value_limit"]
    assert "NASA's rate limits and data terms apply" in body["next_step"]["plan"]["note"]


def test_multi_place_handoff_suggests_one_call_per_place(payload, monkeypatch):
    regions = ["GRC", "DNK"]
    payload["filters"]["region_ids"] = regions
    monkeypatch.setattr(power, "_read_weights", lambda *args: (
        {region: {(1277, 575): 1} for region in regions}, {region: region for region in regions},
    ))
    monkeypatch.setattr(power, "_requests", lambda *args: [{"url": power.BASE, "estimated_values": 100}] * 7)
    status, body = execute(payload)
    assert status == 200 and body["query_mode"] == "remote_handoff"
    assert "Try one get_data call per place first." in body["guidance"]["message"]
    assert body["next_step"]["plan"]["reason"] == "request_limit"
    assert body["next_step"]["plan"]["exceeded_limits"] == ["request_limit"]


@pytest.mark.parametrize("loc_id", ["USA-CA-075-010101", "CAN-ON-3520", "AUS-NSW-117", "GBR-E92000001-E09000033"])
def test_unmapped_native_id_names_global_lookup(payload, monkeypatch, loc_id):
    payload["filters"]["region_ids"] = [loc_id]
    monkeypatch.setattr(power, "administrative_loc_id_aliases", lambda ids: {})
    status, body = execute(payload)
    assert status == 400
    assert loc_id in body["error"]["message"]
    assert "No indexed exact counterpart" in body["error"]["message"]
    assert "resolve_point" in body["error"]["message"] and "scope_id=GLOBAL" in body["error"]["message"]
    result = _tool_result(normalize_data_tool_error("get_data", body, status_code=status), is_error=True)["structuredContent"]
    assert result["error"]["code"] == "invalid_remote_query"
    assert result["error"]["details"] == {"reason": "no_indexed_region_binding", "loc_ids": [loc_id]}
    arguments = {"loc_id": loc_id}
    if loc_id != "USA-CA-075-010101":
        arguments.update(connection_group="overlaps", connection_family="global_country_admin")
    assert result["next_step"] == {
        "action": "inspect_boundary_relationships", "tool": "get_loc_id_info",
        "endpoint": "/mcp/geography", "arguments": arguments,
    }
    assert result["guidance"]["action"] == "inspect_boundary_relationships"


def test_invalid_remote_metric_keeps_contract_help(payload):
    payload["metrics"] = ["UNKNOWN"]
    status, body = execute(payload)
    assert status == 400
    result = normalize_data_tool_error("get_data", body, status_code=status)
    assert result["next_step"]["tool"] == "get_tool_help"


@pytest.mark.parametrize(("exception", "availability"), [
    (MCPExecutionCapacityError("busy"), "execution_capacity"),
    (MCPExecutionTimeoutError("timed out", timeout_seconds=45), "execution_timeout"),
    (duckdb.IOException("unavailable"), "crosswalk_unavailable"),
])
def test_mcp_remote_execution_errors_say_to_retry(payload, monkeypatch, exception, availability):
    async def unavailable(*args, **kwargs):
        raise exception

    monkeypatch.setattr("mapmover.dataset_query_service.run_mcp_blocking", unavailable)
    status, body = execute(payload)
    assert status == 503
    result = _tool_result(normalize_data_tool_error("get_data", body, status_code=status), is_error=True)["structuredContent"]
    assert result["error"]["code"] == "remote_query_unavailable"
    assert "api_status" not in result
    assert result["availability_status"] == result["clarification"]["reason"] == availability
    assert result["guidance"]["action"] == result["next_step"]["action"] == "wait_then_retry"


@pytest.mark.parametrize(("upstream", "api_status"), [(None, "api_down"), (503, "api_down"), (429, "api_rate_limited"), (200, "invalid_api_response")])
def test_outage_return_contains_status_and_retry_query(payload, monkeypatch, upstream, api_status):
    def provider(*args, **kwargs):
        if upstream is None:
            raise requests.Timeout()
        response = requests.Response()
        response.status_code = upstream
        response._content = b"not JSON"
        return response

    monkeypatch.setattr(power.requests, "get", provider)
    status, body = execute(payload)
    assert status == (502 if upstream == 200 else 503)
    assert body["api_status"] == api_status and body["error"]["details"]["upstream_status"] == upstream
    assert body["next_step"]["url"].startswith(power.BASE)
    assert body["guidance"]["action"] == "retry_source_query"
    result = _tool_result(normalize_data_tool_error("get_data", body, status_code=status), is_error=True)["structuredContent"]
    assert result["error"]["code"] == "remote_" + api_status
    assert result["next_step"]["action"] == "retry_source_query"
    assert result["clarification"]["reason"] == "provider_failure"
    assert power.add_remote_catalog({})["packs"][0]["access_mode"] == "remote"


def test_local_grid_year_paging_and_strict_identity(payload, monkeypatch, tmp_path):
    table = str(tmp_path / power.PACKS[PACK_ID].crosswalk)
    grids = {("GLOBAL", None): (table, "1.3.0"), ("USA", 2010): (table, "1.4.4"),
             ("USA", 2026): (table, "1.4.4")}
    monkeypatch.setattr(power, "_selected_grids", lambda key: grids if key == PACK_ID else None)
    config = power.configured_pack(PACK_ID)
    monkeypatch.setenv("NASA_POWER_GRID_PIN", "a" * 64)
    monkeypatch.setattr(power, "_fetch", lambda plan, pack, cells: (
        {c: {METRIC: {"202402": 11.5}} for c in cells}, -999, [], {}))
    payload["filters"]["boundary_year"] = 2010
    status, response = execute(payload)
    assert status == 200 and response["rows"][0][METRIC] == 11.5
    assert "boundary_year=2010" in response["crosswalks"]["USA-CA-075"]
    page = power.crosswalk_page(PACK_ID, config, "USA-CA-075", 0, 1, 2010)
    assert page["boundary_year"] == 2010 and "boundary_year=2010" in page["next_url"]
    with pytest.raises(ValueError, match="boundary_year"):
        power.crosswalk_page(PACK_ID, config, "USA-CA-075", 0, 1, 2017)
    monkeypatch.setattr(power, "administrative_loc_id_aliases", lambda _: pytest.fail("Unexpected alias"))
    assert not power.crosswalk_page(PACK_ID, config, "USA-CA-OLD", 0, 1, 2010)["cells"]
    with pytest.raises(power.UnindexedPowerRegions):
        power._read_weights(table, None, ["USA-CA-OLD"], exact=True)


def test_power_collection_checks_grid_year_and_bytes(tmp_path):
    import hashlib

    folder = tmp_path / "objects"
    folder.mkdir()
    content = b"local POWER partition"
    key = hashlib.sha256(content).hexdigest()
    table = folder / (key + ".parquet")
    table.write_bytes(content)
    geos = [{"scope": "GLOBAL", "release": "global", "version": "1.3.0"}]
    geos += [{"scope": "USA", "source_year": year, "release": "usa", "version": "1.4.4"}
             for year in (2010, 2020, 2026)]
    doc = {"schema": "local_grid_collection_v1", "geometries": geos,
           "bindings": {PACK_ID: {"grid_sha256": "b"*64}},
           "coverage": {"partitions": [dict(g, grid_sha256="b"*64, output_sha256=key) for g in geos]}}
    pin = hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    (tmp_path / "bridge.json").write_text(json.dumps(dict(doc, bridge_sha256=pin)))
    with pytest.raises(ValueError, match="selection"):
        power._grid_files(str(tmp_path), "bad", PACK_ID)
    assert power._grid_files(str(tmp_path), pin, PACK_ID)["USA", 2010] == (str(table), "1.4.4")
    table.write_bytes(b"modified")
    power._grid_files.cache_clear()
    with pytest.raises(ValueError, match="content differs"):
        power._grid_files(str(tmp_path), pin, PACK_ID)


def test_three_grids_one_pack_and_aliases(monkeypatch):
    from mapmover.data_loading import get_pack_metadata
    monkeypatch.setattr(power, "configured_pack", lambda key: (power.PACKS[key], "weights", None))
    monkeypatch.setattr(power, "_selected_grids", lambda key: None)
    catalog = power.add_remote_catalog({"packs": [], "sources": []})
    assert power.add_remote_catalog(catalog) == catalog
    pack, = catalog["packs"]
    assert pack["pack_id"] == power.PACK and not is_paid(pack)
    monkeypatch.setattr("mapmover.data_loading.load_catalog", lambda: catalog)
    assert pack_effective_access(power.PACK)["allow"]
    assert pack["source_count"] == 3 and pack["metric_count"] == 10
    detail = mcp_full_pack_detail(dict(pack, sources=catalog["sources"]), catalog="data")
    assert len({s["grid_resolution"] for s in detail["sources"]}) == 3
    assert detail["next_step"]["arguments"]["pack_id"] == power.PACK
    for key, config in power.PACKS.items():
        sid = key + "_monthly"
        assert get_pack_metadata(key, catalog)["source_ids"] == [sid]
        assert power.source_pack(sid) == power.source_pack(None, [config.metrics[0][0]]) == key
    with pytest.raises(ValueError):
        power.source_pack(None, ["T2M", "IMERG_PRECTOT"])


def test_consolidated_query_uses_source_grid(payload, monkeypatch):
    payload.update(pack_id=power.PACK, source_id=PACK_ID+"_monthly")
    payload["filters"]["time"] = {"value": "2024-02"}
    def provider(url, **kwargs):
        assert parse_qs(urlparse(url).query)["community"] == ["HY"]
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"features": [
            {"geometry": {"coordinates": [lon, 37.75]},
             "properties": {"parameter": {METRIC: {"202402": 4.0}}}}
            for lon in (-122.45, -122.35)]}).encode()
        return response
    monkeypatch.setattr(power.requests, "get", provider)
    status, body = execute(payload)
    assert status == 200 and body["pack_id"] == power.PACK and body["source_id"] == payload["source_id"]
    assert body["rows"][0][METRIC] == 4
    assert execute(dict(payload, metrics=["T2M"]))[0] == 400
    assert execute(dict(payload, source_id="unknown"))[0] == 400


def test_monthly_pages_keep_sparse_periods_in_order(payload, monkeypatch):
    payload.update(pack_id=power.PACK, source_id=PACK_ID+"_monthly", limit=2)
    payload["filters"]["time"] = {"value": 2024}
    monkeypatch.setattr(power, "_fetch", lambda plan, pack, cells: (
        {cell: {METRIC: {f"2024{m:02}": m for m in (5, 1, 3, 2)}} for cell in cells}, -999, [], {}))
    for offset, expected in [(0, [1, 2]), (2, [3, 5]), (4, [])]:
        status, body = execute(dict(payload, offset=offset))
        assert status == 200
        assert [r[METRIC] for r in body["rows"]] == expected
        assert body["total_rows"] == 4 and body["offset"] == offset
        assert body["next_offset"] == (2 if offset == 0 else None)
        assert body["truncated"] == (offset == 0)
    for invalid in (-1, True, 1.5, "2", 10001):
        assert execute(dict(payload, offset=invalid))[0] == 400


def test_power_plan_and_source_limits(payload, monkeypatch):
    monkeypatch.setattr(power, "_fetch", lambda *a: pytest.fail("A plan cannot fetch observations"))
    config = power.configured_pack(PACK_ID)
    plan = power.query_remote(PACK_ID, config, payload, plan_only=True)
    assert plan["plan_only"] and plan["query_mode"] == "remote_fetch"
    pack, = power.add_remote_catalog(dict(packs=[], sources=[]))["packs"]
    assert pack["pack_version"] == "1.1.0"
    assert power.legacy_detail(PACK_ID, power.add_remote_catalog(dict(packs=[], sources=[])))["pack_version"] == "1.1.0"
    assert pack["delivery"] == "remote" and pack["bridge_type"] == "remote_data"
    assert pack["remote_access"]["sources"][PACK_ID+"_monthly"]["limits"]["max_metrics"] == 1
    assert pack["remote_access"]["limits"]["max_values"] == power.DIRECT_VALUES
    assert pack["remote_access"]["limits"]["max_regions"] == 50


def test_pages_share_successful_nasa_read(payload, monkeypatch):
    payload["filters"]["time"] = {"value":2024}
    calls = []

    def provider(url, **kwargs):
        calls.append(url)
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"features":[
            {"geometry":{"coordinates":[lon,37.75]}, "properties":{"parameter":{METRIC:{"202401":3,"202402":4}}}}
            for lon in (-122.45,-122.35)]}).encode()
        return response

    monkeypatch.setattr(power.requests,"get",provider)
    monkeypatch.setattr(power, "_fetch_cells", power.lru_cache()(power._fetch_cells.__wrapped__))
    assert execute(dict(payload,limit=1))[1]["next_offset"] == 1
    assert execute(dict(payload,limit=1,offset=1))[1]["rows"][0][METRIC] == 4
    assert len(calls) == 1


def test_us_zip_uses_county_overlap_guidance(payload, monkeypatch):
    from mapmover.runtime import reference_graph
    monkeypatch.setattr(power, "administrative_loc_id_aliases", lambda ids: {})
    monkeypatch.setattr(reference_graph, "relationships_for_loc_id", lambda *a, **kw: [
        dict(source_loc_id="USA-ZCTA-33139", target_loc_id="USA-FL-086",
             relationship_type="spatial_overlap", source_area_share=1)])
    monkeypatch.setattr(reference_graph, "identities", lambda ids: [])
    payload["filters"]["region_ids"] = ["USA-ZCTA-33139"]
    status, body = execute(payload)
    assert status == 400
    assert "USA-FL-086" in body["error"]["message"]
    assert "GLOBAL" not in body["error"]["message"]
    assert body["next_step"]["arguments"]["connection_family"] == "admin_2"


def test_power_native_country_routes_preserve_global_ids(payload, monkeypatch, tmp_path):
    table = str(tmp_path / power.PACKS[PACK_ID].crosswalk)
    grids = {("GLOBAL", None): (table, "1.3.0"),
             ("CAN", 2016): (table, "1.5.0"), ("CAN", 2021): (table, "1.5.0"),
             ("USA", 2026): (table, "1.4.7")}
    monkeypatch.setattr(power, "_selected_grids", lambda key: grids if key == PACK_ID else None)
    monkeypatch.setenv("NASA_POWER_GRID_PIN", "a" * 64)
    requests = []

    def weights(path, supplement, group, *, exact):
        requests.append((group, exact))
        return {loc: {(1277, 575): 1.0} for loc in group}, {loc: loc for loc in group}

    monkeypatch.setattr(power, "_read_weights", weights)
    config = power.configured_pack(PACK_ID)
    payload["filters"]["region_ids"] = ["CAN-BC-5935", "CAN-G1", "USA-CA-075"]
    result = power.query_remote(PACK_ID, config, payload, plan_only=True)
    assert requests == [(["CAN-BC-5935"], True), (["CAN-G1"], False), (["USA-CA-075"], True)]
    assert result["provenance"]["boundary_selection"] == {"CAN": 2021, "GLOBAL": "undated", "USA": 2026}
    assert result["provenance"]["geometry"]["USA"]["geometry_release"] == "1.4.7"
    assert "boundary_year=2021" in result["crosswalks"]["CAN-BC-5935"]
    assert "boundary_year" not in result["crosswalks"]["CAN-G1"]
    payload["filters"].update(region_ids=["CAN-BC-5935"], boundary_year=2016)
    assert power.query_remote(PACK_ID, config, payload, plan_only=True)["provenance"]["boundary_selection"] == {"CAN": 2016}
    payload["filters"]["boundary_year"] = 2026
    with pytest.raises(ValueError, match="No indexed CAN boundary_year"):
        power.query_remote(PACK_ID, config, payload, plan_only=True)
    assert power.crosswalk_page(PACK_ID, config, "CAN-BC-5935", 0, 1)["boundary_year"] == 2021


def test_missing_month_shows_earlier_observation_without_another_fetch(payload, monkeypatch):
    calls = []
    def fetch(plan, pack, cells):
        calls.append(plan)
        return {c: {METRIC: {"202402": 2, "202404": 4, "202405": -999}} for c in cells}, -999, [], {}
    monkeypatch.setattr(power, "_fetch", fetch)
    payload["filters"]["time"] = {"value": "2024-03"}
    status, body = execute(payload)
    assert status == 200 and len(calls) == 1
    assert body["rows"][0]["time"] == "2024-02"
    note, = [w for w in body["warnings"] if w["code"] == "previous_available"]
    assert "2024-03" in note["message"] and "2024-02" in note["message"]
    assert note["age"] == 1 and note["age_unit"] == "month"
    payload["filters"]["time"]["max_age"] = 0
    assert execute(payload)[1]["rows"] == []
    payload["filters"]["time"].pop("max_age")
    payload["filters"]["time"]["fallback"] = "exact"
    assert execute(payload)[1]["rows"] == []
    payload["filters"]["time"] = {"value": "2024-01"}
    assert execute(payload)[1]["rows"] == []


@pytest.mark.parametrize("facade,expected", [
    ("free/data", "/mcp/free/geometry"), ("free/research", "/mcp/free/research"),
    ("research", "/mcp/research"), ("free", "/mcp/free"), ("data", "/mcp/geography"),
])
def test_unmapped_boundary_handoff_keeps_access_scope(payload, monkeypatch, facade, expected):
    from starlette.requests import Request
    from mapmover.mcp_facade_catalog import _facade_tool_names

    req = Request({"type": "http", "method": "POST", "path": "/mcp/" + facade,
                   "headers": [], "client": ("127.0.0.1", 1), "query_string": b""})
    req.state.mcp_facade_pack_id = facade
    payload["filters"]["region_ids"] = ["CAN-ON-3520"]
    monkeypatch.setattr(power, "administrative_loc_id_aliases", lambda ids: {})
    response = asyncio.run(execute_query_dataset_payload(req, payload))
    body = json.loads(response.body)
    assert response.status_code == 400, body.get("error")
    step = body["next_step"]
    assert step["endpoint"] == expected
    assert step["tool"] in _facade_tool_names(expected.removeprefix("/mcp/"))
