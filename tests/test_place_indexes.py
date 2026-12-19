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
    b = p.query(dict(req, offset=a["next_offset"]))
    assert a["rows"] == [] and a["row_count"] == 0 and a["truncated"]
    assert [x["path"] for x in a["next_step"]["items"] + b["next_step"]["items"]] == [
        "0",
        "1",
        "2",
    ]
    assert b["next_offset"] is None and not b["truncated"]
    with pytest.raises(ValueError):
        p.query(dict(req, filters={"region_ids": ["PAN", "CAN"]}))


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
    assert p.query(req)["availability_status"] == "no_exact_date"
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
