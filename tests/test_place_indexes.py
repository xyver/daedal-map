import json

import pytest
from mapmover.runtime import place_indexes as p


@pytest.fixture
def source(monkeypatch):
    def select(key):
        return dict(
            objects={**dict.fromkeys("0123456789abcdef", "area"), "source": "source"},
            build_id="build",
            revision="release",
            global_manifest="manifest",
            citation="provider",
            geometry_version="1.3.0",
        )

    source = dict(
        names=[
            dict(code=k, name=k, aliases=a)
            for k, a in (
                ("PAB", "balboa"),
                ("USD", "US dollar"),
                ("CAD", "Canadian dollars"),
            )
        ],
        periods={"PAN": [dict(code=k, start=None, end=None) for k in ("PAB", "USD")]},
        source="https://example.org",
        revision="revision",
        component="ODbL",
        terms="license",
        tiles=[dict(path=str(i), bytes=8) for i in range(3)],
    )
    monkeypatch.setattr(p, "active", select)
    monkeypatch.setattr(
        p,
        "_object",
        lambda root, owner, key: (
            source if key == "source" else {"PAN": ["PAN", [0, 1, 2]]}
        ),
    )
    return source


def test_handoff_is_not_an_observation(source):
    req = dict(
        pack_id="global_building_atlas",
        metrics=["building_files"],
        filters={"region_ids": ["PAN"]},
        limit=2,
    )
    a = p.query(req)
    assert a["guidance"]["action"] == "download_files"
    assert "offset=2" in a["next_step"]["instructions"]
    assert a["next_step"]["items"][0]["url"] == "https://example.org/resolve/revision/0?download=true"
    b = p.query(dict(req, offset=a["next_offset"]))
    assert a["rows"] == [] and a["row_count"] == 0 and a["truncated"]
    assert [x["path"] for x in a["next_step"]["items"] + b["next_step"]["items"]] == [
        "0",
        "1",
        "2",
    ]
    assert (
        a["item_count"] == 2 and a["total_items"] == 3 and a["result_kind"] == "files"
    )
    assert b["next_step"]["page_transfer_bytes"] == 8
    assert (
        b["next_step"]["total_transfer_bytes"] == a["next_step"]["transfer_bytes"] == 24
    )
    assert b["next_offset"] is None and not b["truncated"]
    with pytest.raises(ValueError):
        p.query(dict(req, filters={"region_ids": ["PAN", "CAN"]}))


def test_large_building_selection_pages_links_only(source, monkeypatch):
    source.update(source="https://huggingface.co/datasets/zhu-xlab/GBA.ODbLPolygon",
                  revision="a" * 40, tiles=[
                      dict(path=f"northamerica/w{i:03}_n40_w{i-5:03}_n35.geojson",
                           bounds=[5-i, 35, 10-i, 40], bytes=1_000_000_000,
                           sha256="b" * 64, git_oid="c" * 40) for i in range(5, 97)
                  ])
    monkeypatch.setattr(p, "_object", lambda root, owner, key:
                        source if key == "source" else {"USA": ["USA", list(range(92))]})
    req = dict(pack_id="global_building_atlas", metrics=["building_files"], filters={"region_ids": ["USA"]})
    first = p.query(req)
    assert first["limit"] == first["item_count"] == first["next_offset"] == 5
    assert first["next_step"]["total_transfer_bytes"] == 92_000_000_000
    assert first["next_step"]["page_transfer_bytes"] == 5_000_000_000
    assert len(json.dumps(first).encode()) < 6000
    paths = []
    for offset in range(0, 92, 5):
        page = p.query(dict(req, offset=offset))
        paths.extend(item["path"] for item in page["next_step"]["items"])
        assert page["next_offset"] == (offset + 5 if offset < 90 else None)
    assert paths == [tile["path"] for tile in source["tiles"]]
    assert p.query(dict(req, limit=100))["item_count"] == 92


def test_explicit_tender_and_rate(source, monkeypatch):
    filters = dict(region_ids=["PAN"], time={"value": "2024-01-05"})
    req = dict(pack_id="currency_fx", filters=filters, metrics=["currency_code"])
    assert p.query(req)["currencies"] == ["PAB", "USD"]
    req["metrics"] = ["exchange_rate"]
    with pytest.raises(ValueError, match="Choose"):
        p.query(req)
    filters["equals"] = {"base": "Canadian dollars (CAD)", "currency": "US dollar"}

    def rate(day, base, quote):
        assert (day, base, quote) == ("2024-01-05", "CAD", "USD")
        return None

    monkeypatch.setattr(p, "_rate", rate)
    result = p.query(req)
    assert result["availability_status"] == "no_exact_date"
    assert result["rows"] == [] and result["guidance"]["action"] == "review_date"
    assert "2024-01-05" in result["guidance"]["message"]
    filters["equals"]["currency"] = "CAD"
    with pytest.raises(ValueError):
        p.query(req)


def test_cmip6_requires_month_and_scenario(source):
    req = dict(
        pack_id="cmip6",
        metrics=["tas"],
        filters={"region_ids": ["PAN"], "time": {"value": "2024-01"}},
    )
    with pytest.raises(ValueError, match="scenario"):
        p.query(req)
    req["filters"].update(equals={"scenario": "ssp585"}, time={"value": "2101-01"})
    with pytest.raises(ValueError, match="2100-12"):
        p.query(req)


def test_empty_files_and_pinned_boundary(source, monkeypatch):
    monkeypatch.setattr(
        p,
        "_object",
        lambda root, owner, key: source if key == "source" else {"ATA": ["ATA", []]},
    )
    req = dict(
        pack_id="global_building_atlas",
        metrics=["building_files"],
        filters={"region_ids": ["ATA"]},
    )
    result = p.query(req)
    assert result["availability_status"] == "no_indexed_files"
    assert "unknown" in result["next_step"]["instructions"]
    assert result["guidance"]["action"] != "download_files"
    assert result["total_items"] == result["next_step"]["page_transfer_bytes"] == 0
    assert result["geometry"]["boundary"]["loc_id"] == "ATA"
    assert "path" not in result["geometry"]["boundary"]


def test_pair_coverage_and_fx_choices(source):
    req = dict(
        pack_id="currency_fx",
        metrics=["exchange_rate"],
        filters=dict(region_ids=["PAN"], time={"value": "2024-01-05"}),
    )
    with pytest.raises(p.IndexQueryError) as err:
        p.query(req)
    assert err.value.code == "currency_selection_required"
    assert err.value.details["valid_choices"] == ["PAB", "USD"]
    req["filters"]["equals"] = {"currency": "PAB"}
    with pytest.raises(p.IndexQueryError) as err:
        p.query(req)
    assert err.value.code == "unsupported_currency_pair"
    for day, base, quote in [
        ("1998-01-02", "USD", "CAD"),
        ("2024-01-05", "USD", "HRK"),
    ]:
        with pytest.raises(p.IndexQueryError) as err:
            p._check_pair(day, base, quote)
        assert err.value.code == "date_out_of_range"
    p._check_pair("2024-01-06", "USD", "CAD")
    p._check_pair("1990-01-01", "PAB", "PAB")


def test_weekend_rate_discloses_previous_publication_and_supports_exact(source, monkeypatch):
    from unittest.mock import MagicMock
    response = MagicMock(status_code=200)
    response.__enter__.return_value = response
    monkeypatch.setattr(p.requests, "get", lambda *a, **kw: response)
    monkeypatch.setattr(p, "GATE", MagicMock())
    def publish(day):
        response.raw.read.return_value = json.dumps([dict(date=day, base="CAD", quote="USD", rate=0.75)]).encode()
    publish("2024-01-05")
    period = {"value": "2024-01-06"}
    req = dict(pack_id="currency_fx", metrics=["exchange_rate"],
               filters=dict(region_ids=["PAN"], time=period, equals={"base": "CAD", "currency": "USD"}))
    result = p.query(req)
    assert result["rows"][0]["time"] == "2024-01-05"
    assert result["requested_date"] == "2024-01-06"
    assert all(day in result["warnings"][0]["message"] for day in ("2024-01-05", "2024-01-06"))
    assert result["rows"][0]["fallback_age_unit"] == "day"
    period["max_age"] = 0
    assert p.query(req)["rows"] == []
    period.pop("max_age")
    period["fallback"] = "exact"
    assert p.query(req)["rows"] == []
    publish("2024-01-06")
    assert "warnings" not in p.query(req)
    publish("2024-01-07")
    with pytest.raises(RuntimeError, match="Unexpected FX date"):
        p.query(req)
