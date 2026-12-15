import hashlib

import pandas as pd
import pytest

from mapmover.runtime import family_display as display


@pytest.mark.parametrize("case", ["ok", "drift", "wrong_hash", "wrong_edition", "duplicate", "unavailable"])
def test_apply_after_exact_selection(monkeypatch, case):
    digest = "a"*64
    path = f"geometry/countries/CAN/releases/1.4.0/display/{digest}.parquet"
    row = dict(path=path, source="source", source_sha256="b"*64, sha256=digest,
               representation="display", identity=["loc_id", "source_release"], editions=["2025"])
    doc = dict(version="1.4.0", runtime={"display_selection": {"families": [row]}},
               objects=[dict(sha256=digest, source_paths=[path]), dict(sha256="b"*64, source_paths=["source"])])
    monkeypatch.setattr(display.loader, "resolve_country_display_release", lambda _: dict(country="CAN", manifest=doc))
    exact = pd.DataFrame(dict(loc_id=["CAN-A"], source_release=["2024" if case=="wrong_edition" else "2025"],
                              geometry=[b"exact"]), index=[12])

    def query(*args, **kwargs):
        if case=="unavailable":
            raise OSError()
        match = dict(identity='["CAN-A","2025"]', geometry=b"small",
                     exact_geometry_hash=hashlib.sha256(b"other" if case=="drift" else b"exact").hexdigest(),
                     display_geometry_hash=hashlib.sha256(b"wrong" if case=="wrong_hash" else b"small").hexdigest())
        return pd.DataFrame([match]*(2 if case=="duplicate" else 1))

    monkeypatch.setattr(display.geometry, "select_bank", query)
    result = display.apply_family_display("CAN", exact)
    assert result.at[12, "geometry"] == (b"small" if case=="ok" else b"exact")
    assert exact.at[12, "geometry"] == b"exact"
