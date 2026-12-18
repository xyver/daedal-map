from datetime import date
import random

import pytest

from mapmover.runtime import gdex, nasa_power
from mapmover.runtime.grid_requests import Budget, area, plan_grid


def test_sparse_seam_and_deterministic_partition():
    cells = [(5, 1439), (6, 0), (7, 1439)]
    result = plan_grid(cells, Budget(3, 2, 4))
    assert result.fits and result.values == 4
    assert result.boxes == ((5, 7, 1439, 1439), (6, 6, 0, 0))
    assert result == plan_grid(reversed(cells), Budget(3, 2, 4))


def test_budget_dimensions_and_dense_split():
    cells = [(i, j) for i in range(4) for j in range(4)]
    assert plan_grid(cells, Budget(8, 4, 32), values_per_cell=2).fits
    for budget in [Budget(7, 4, 32), Budget(8, 3, 32), Budget(8, 4, 31)]:
        assert not plan_grid(cells, budget, values_per_cell=2).fits
    with pytest.raises(ValueError):
        plan_grid([], Budget(1, 1, 1))


def test_random_plans_never_duplicate_or_drop_cells():
    rnd = random.Random(734)
    for _ in range(100):
        cells = {(rnd.randrange(32), rnd.randrange(50)) for _ in range(rnd.randrange(1, 200))}
        budget = Budget(rnd.randrange(50, 400), rnd.randrange(1, 12), rnd.randrange(300, 1500))
        p = plan_grid(cells, budget, values_per_cell=2)
        covered = set()
        for t, b, l, r in p.boxes:
            box = {(i, j) for i in range(t, b+1) for j in range(l, r+1)}
            assert box & cells and not box & covered
            covered.update(box)
        assert cells <= covered and len(p.boxes) <= budget.requests
        assert p.values == 2 * len(covered)
        assert p.largest == 2 * max(map(area, p.boxes))
        assert p.fits == (p.values <= budget.total and p.largest <= budget.per_request)


def test_nasa_sparse_points_avoid_padded_region():
    pack = nasa_power.PACKS["nasa_power_imerg_precipitation"]
    day = date(2020, 1, 1)
    requests = nasa_power._requests(pack, {(1200, 500), (1280, 580)}, ["IMERG_PRECTOT"], day, day)
    assert len(requests) == 2
    assert all(p["provider_cells"] == 1 and p["estimated_values"] == 13 for p in requests)


def test_provider_cooldown_preserves_successful_tiles(monkeypatch):
    from unittest.mock import MagicMock

    monkeypatch.setattr(gdex, "_GATE", gdex.ProviderGate(2.5))
    monkeypatch.setattr(gdex.time, "monotonic", lambda: 100.)
    monkeypatch.setattr(gdex.time, "sleep", lambda seconds: None)
    response = MagicMock()
    response.__enter__.return_value = response
    response.status_code = 200
    response.iter_content.return_value = [b"verified"]
    get = MagicMock(return_value=response)
    monkeypatch.setattr(gdex.requests, "get", get)
    gdex.fetch.cache_clear()
    try:
        assert gdex.fetch("first") == "verified"
        response.status_code = 429
        response.headers = {"Retry-After": "42"}
        with pytest.raises(gdex.RateLimited) as exc:
            gdex.fetch("second")
        assert exc.value.seconds == 42
        assert gdex.fetch("first") == "verified"
        with pytest.raises(gdex.ProviderBusy) as busy:
            gdex.fetch("third")
        assert busy.value.seconds == 42
        assert get.call_count == 2
    finally:
        gdex.fetch.cache_clear()


def test_overlapping_places_use_one_fetch_per_rectangle(monkeypatch):
    groups = {"USA": {(0, 0): .75, (720, 500): .25}, "USA-CO": {(720, 500): 1}}
    monkeypatch.setattr(gdex, "binding", lambda *args: ([2020], "hash", {"source_year": 2026}))
    monkeypatch.setattr(gdex, "weights_many", lambda *args: groups)
    calls = []
    monkeypatch.setattr(gdex, "fetch", lambda url: calls.append(url))

    def decode(body, year, months, box, field):
        t, b, l, r = box
        assert t == b and l == r
        if t == 0:
            yield 1, t, l, 273.15
        else:
            yield 1, t, l, 293.15
            yield 2, t, l, 283.15

    monkeypatch.setattr(gdex, "decode", decode)
    payload = dict(filters=dict(region_ids=list(groups), time=dict(value=2020)), limit=4)
    result = gdex.query(payload)
    assert len(set(calls)) == len(calls) == 2
    assert result["provenance"]["cells"] == 2 and result["truncated"]
    assert [r[gdex.METRIC] for r in result["rows"]] == pytest.approx([5, 20, 10, 10])
    assert result["rows"][2]["valid_area_fraction"][gdex.METRIC] == .25
    assert result["rows"][3]["valid_area_fraction"][gdex.METRIC] == 1
    monkeypatch.setattr(gdex, "BUDGET", Budget(10, 8, 24))
    assert gdex.query(payload)["query_mode"] == "remote_handoff"
    assert len(calls) == 2


def test_shared_grid_routes_are_bound_to_one_edition():
    from mapmover.runtime.grid_requests import grid_routes
    geo = dict(scope="GLOBAL", release="a")
    part = dict(geo, grid_sha256="a"*64, output_sha256="b"*64)
    doc = dict(bindings={"weather": dict(grid_sha256="a"*64)}, geometries=[geo],
               coverage=dict(partitions=[part, dict(part, grid_sha256="c"*64)]))
    routes = grid_routes(doc, "weather", {"GLOBAL"})
    assert routes == {("GLOBAL", None): ("b"*64, dict(geo, source_year=None))}
    doc["coverage"]["partitions"].append(part)
    with pytest.raises(ValueError):
        grid_routes(doc, "weather", {"GLOBAL"})
    doc["coverage"]["partitions"].pop()
    geo["release"] = "b"
    with pytest.raises(ValueError):
        grid_routes(doc, "weather", {"GLOBAL"})
