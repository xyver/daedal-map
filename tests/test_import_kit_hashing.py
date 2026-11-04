"""Import kit hashing and atomic writes.

The kit is the one hashing and atomic-write implementation for every import
and build tool, so these lock its outputs: digests match hashlib, a JSON
fingerprint ignores key order, and a failed write leaves the target intact.
"""

from __future__ import annotations

import hashlib
import json

import pytest

from import_kit import atomic_io, hashing


def test_file_digest_matches_hashlib(tmp_path):
    path = tmp_path / "a.bin"
    path.write_bytes(b"daedalmap" * 1000)
    hashing.clear_sha256_cache()
    assert hashing.sha256_file(path) == hashlib.sha256(b"daedalmap" * 1000).hexdigest()


def test_bytes_and_json_fingerprint():
    assert hashing.sha256_bytes(b"") == hashlib.sha256(b"").hexdigest()
    assert hashing.json_fingerprint({"b": 1, "a": [2, 3]}) == hashing.json_fingerprint({"a": [2, 3], "b": 1})
    expected = hashlib.sha256(b'{"a":[2,3],"b":1}').hexdigest()
    assert hashing.json_fingerprint({"b": 1, "a": [2, 3]}) == expected


def test_verify_reports_every_mismatch(tmp_path):
    first, second = tmp_path / "1", tmp_path / "2"
    first.write_bytes(b"1")
    second.write_bytes(b"2")
    with pytest.raises(ValueError) as error:
        hashing.verify_sha256_files({first: "0" * 64, second: "f" * 64})
    assert str(first) in str(error.value) and str(second) in str(error.value)


def test_local_cache_reuses_unchanged_parquet(tmp_path):
    path = tmp_path / "x.parquet"
    path.write_bytes(b"not really parquet")
    cache = tmp_path / "cache.json"
    with hashing.local_sha256_cache(cache) as state:
        digest = hashing.sha256_file(path)
    assert state["hashed_files"] == 1
    hashing.clear_sha256_cache()
    with hashing.local_sha256_cache(cache) as state:
        assert hashing.sha256_file(path) == digest
    assert state["persistent_hits"] == 1


def test_atomic_json_is_ascii_lf(tmp_path):
    path = tmp_path / "out" / "receipt.json"
    atomic_io.write_json_atomic(path, {"name": "Zurich", "n": 1})
    raw = path.read_bytes()
    assert b"\r\n" not in raw and raw.endswith(b"\n")
    assert json.loads(raw) == {"name": "Zurich", "n": 1}


def test_failed_write_keeps_target_and_cleans_up(tmp_path):
    path = tmp_path / "target.txt"
    path.write_bytes(b"original")
    with pytest.raises(RuntimeError):
        with atomic_io.atomic_path(path) as temporary:
            temporary.write_bytes(b"partial")
            raise RuntimeError("writer failed")
    assert path.read_bytes() == b"original"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["target.txt"]
