"""Lossless reverse changes from a direct, independently readable newer WKB."""
import hashlib

import numpy as np

BACKEND = "geometry_reverse_delta_v1"


def restore_geometry(change: bytes, base: bytes | None, expected_hash: str) -> bytes:
    """One hop only. Never use a related ID or a neighboring edition as a fallback."""
    change = bytes(change)
    mode = change[:1]
    if mode == b"F":
        result = change[1:]
    elif mode == b"=" and len(change) == 1 and base:
        result = bytes(base)
    elif mode == b"D" and base and len(change) == len(base) + 1:
        offset = len(base) % 8
        values = np.frombuffer(base, dtype="<u8", offset=offset)
        planes = np.frombuffer(change, dtype="u1", offset=offset + 1).reshape(8, -1)
        delta = np.frombuffer(planes.T.tobytes(), dtype="<u8")
        result = change[1:offset+1] + (values + delta).astype("<u8", copy=False).tobytes()
    else:
        raise ValueError("missing or invalid temporal geometry base or delta")
    if hashlib.sha256(result).hexdigest() != expected_hash:
        raise ValueError("temporal geometry reconstruction hash differs")
    return result
