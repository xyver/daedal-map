import hashlib
import json

import pandas as pd
import pytest

from mapmover.runtime import family_display as display


@pytest.mark.parametrize("unit", ["GLOBAL", "MARINE"])
@pytest.mark.parametrize("case", ["valid", "stale", "wrong_owner", "wrong_source", "changed", "duplicate",
                                  "wrong_output", "mixed_root", "bad_prefix", "root"])
def test_domain_after_detail_selection(tmp_path, monkeypatch, unit, case):
    def sha(b):
        return hashlib.sha256(b).hexdigest()
    version, release = "1.3.0", "selected_1"
    prefix = f"geometry/{unit.lower()}/releases/{version}/"
    ref = prefix + "revisions/display/manifest.json"
    path = prefix + "full/display/" + "a"*64 + ".parquet"
    source = dict(path=prefix+"full/families/water_body/shapes.parquet", sha256="b"*64)
    if case=="mixed_root":
        source["path"]="geometry/countries/CAN/releases/1.4.0/admin.parquet"
    exact = {"water_body": source}
    bank = dict(path=path, sha256="a"*64, family="water_body", identity=["loc_id"],
                source=source["path"], source_sha256="c"*64 if case=="wrong_source" else "b"*64,
                prefixes=[None] if case=="bad_prefix" else [unit+"-WATER-"], representation="display")
    manifest = dict(contract="geometry_domain_release_v2", unit=unit, release_version=version,
                    release_id=release, version=version, release_unit=dict(id="USA" if case=="wrong_owner" else unit),
                    runtime=dict(display_selection=dict(contract="domain_display_selection_v1", families=[bank])),
                    family_shape_banks=exact,
                    objects=[dict(sha256=x["sha256"], source_paths=[x["path"]]) for x in (source,bank)])
    body = json.dumps(manifest).encode()
    (tmp_path/ref).parent.mkdir(parents=True)
    (tmp_path/ref).write_bytes(body)
    active = dict(release_id=release, release_version=version,
                  runtime_artifacts=dict(family_shape_banks=exact),
                  manifest=dict(path=ref, sha256="0"*64 if case=="stale" else sha(body)))
    profile = dict(active_release=active, release_id=release, release_version=version,
                   release_profile="selected_display", release_unit_id=unit, family_ids=["water_body"])
    monkeypatch.setattr(display.loader, "GEOMETRY_DIR", tmp_path/"geometry")
    monkeypatch.setattr(display.loader, "load_geometry_catalog", lambda: dict(domain_profiles=[profile]))
    loc = unit+"-WATER" if case=="root" else unit+"-WATER-1"
    frame = pd.DataFrame(dict(loc_id=[loc],geometry=[b"exact"]))
    def query(file, fields, in_filters):
        assert file==tmp_path/path and in_filters=={"identity":[json.dumps([loc])]}
        row = dict(identity=json.dumps([loc]), exact_geometry_hash=sha(b"new" if case=="changed" else b"exact"),
                   display_geometry_hash=sha(b"bad" if case=="wrong_output" else b"display"), geometry=b"display")
        return pd.DataFrame([row]*(2 if case=="duplicate" else 1))
    monkeypatch.setattr(display.geometry, "select_bank", query)
    result = display.apply_family_display(unit, frame)
    assert result.geometry[0] == (b"display" if case in ("valid","root") else b"exact")
    assert frame.geometry[0] == b"exact"
