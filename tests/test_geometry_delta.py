"""Reader safety for archived WKB differences."""
import hashlib
import pytest

from mapmover.runtime.geometry_delta import restore_geometry
from mapmover.runtime.detail_temporal_routes import validate_delta_base


def test_exact_and_changed_shape_with_odd_length():
    old = b"!" + bytes.fromhex("02000000000000000000000000000000")
    base = b"?" + bytes.fromhex("01000000000000000100000000000000")
    digest = hashlib.sha256(old).hexdigest()
    change = b"D!" + bytes([1,255]) + bytes([0,255])*7
    assert restore_geometry(change, base, digest) == old
    assert restore_geometry(b"F"+old, None, digest) == old
    assert restore_geometry(b"=", old, digest) == old
    for bad in (b"=", change, b"X", b"D", b"F"):
        with pytest.raises(ValueError):
            restore_geometry(bad, None, digest)
    with pytest.raises(ValueError, match="hash"):
        restore_geometry(change, old, digest)


def test_wrong_base_year_and_chained_patches_are_rejected():
    latest = dict(source_year=2026, geometry_index="new", geometry_index_sha256="a"*64)
    old = dict(source_year=2025, delta_base=latest)
    validate_delta_base(old, latest)
    for incorrect in [None, dict(latest, source_year=2025), dict(latest, storage_backend="geometry_reverse_delta_v1"),
                      dict(latest, geometry_index="other")]:
        with pytest.raises(ValueError):
            validate_delta_base(old, incorrect)
