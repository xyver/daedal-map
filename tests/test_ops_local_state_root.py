"""Local Ops fixtures use an explicit root, not a sibling private checkout."""

import gzip
import json

from mapmover.ops import live_state


def test_local_ops_state_reads_only_the_opted_in_root(tmp_path, monkeypatch):
    collector_root = tmp_path / "collectors"
    snapshot = collector_root / "tc_nhc" / "snapshot.json"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text(json.dumps({"collector": "tc_nhc"}), encoding="utf-8")
    frames = collector_root / "noaa_aurora" / "frames.json.gz"
    frames.parent.mkdir(parents=True)
    frames.write_bytes(gzip.compress(json.dumps({"frames": [1]}).encode("utf-8")))

    monkeypatch.setenv("OPS_LOCAL_LIVE_STATE_ROOT", str(collector_root))
    monkeypatch.setattr(live_state, "get_runtime_config", lambda: {"runtime_mode": "local"})
    monkeypatch.setattr(live_state, "_build_object_store_client", lambda: None)
    monkeypatch.setattr(live_state, "_get_live_state_cache", lambda *_: None)
    monkeypatch.setattr(live_state, "_set_live_state_cache", lambda *_: None)

    monkeypatch.delenv("OPS_ALLOW_LOCAL_LIVE_STATE_FALLBACK", raising=False)
    assert live_state._read_local_live_state_snapshot("tc_nhc") is None
    assert live_state.load_aurora_frame_bundle() == {}

    monkeypatch.setenv("OPS_ALLOW_LOCAL_LIVE_STATE_FALLBACK", "1")
    assert live_state._read_local_live_state_snapshot("tc_nhc") == {"collector": "tc_nhc"}
    assert live_state.load_aurora_frame_bundle() == {"frames": [1]}
    assert live_state._read_local_live_state_snapshot("../tc_nhc") is None
