"""One SHA-256 implementation for import, build, release, and verification tools."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_CACHE: dict[tuple, str] = {}
_CACHE_LOCK = threading.Lock()
_LOCAL_CACHE: ContextVar[dict | None] = ContextVar("artifact_local_hash_cache", default=None)


def is_sha256(value: Any) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def json_fingerprint(value: Any) -> str:
    """Hash of a JSON value with sorted keys and no whitespace."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return sha256_bytes(encoded.encode("ascii"))


def file_stat_identity(path: Path) -> tuple:
    """Identity for trusted local reuse, not a cryptographic content proof."""
    path = Path(path).resolve()
    stat = path.stat()
    return (str(path), stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino, stat.st_dev)


@contextmanager
def local_sha256_cache(path: Path, *, strict: bool = False):
    """Reuse prior hashes of unchanged local Parquets/ZIPs across build runs.

    This disposable cache is only for a trusted local workspace. Metadata JSON
    is always hashed; changed file identity, malformed receipts, and strict mode
    cannot use a persistent hit. Never use it as a publication trust boundary.
    """
    path = Path(path)
    entries = {}
    if path.is_file() and not strict:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(payload, dict) and payload.get("schema_version") == "1.0.0":
                entries = payload.get("entries") or {}
            if not isinstance(entries, dict):
                entries = {}
        except (OSError, ValueError, TypeError):
            entries = {}
    state = {"entries": entries, "strict": strict, "persistent_hits": 0,
             "hashed_files": 0, "hashed_bytes": 0}
    token = _LOCAL_CACHE.set(state)
    try:
        yield state
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".building")
        temporary.write_text(json.dumps({"schema_version": "1.0.0", "entries": state["entries"]},
                                       sort_keys=True, indent=2) + "\n", encoding="utf-8")
        temporary.replace(path)
    finally:
        _LOCAL_CACHE.reset(token)


def sha256_file(
    path: Path,
    progress: Callable[[int, int], None] | None = None,
) -> str:
    """Hash a stable file; reuse only an unchanged local file identity."""
    path = Path(path).resolve()
    before = path.stat()
    key = file_stat_identity(path)
    local = _LOCAL_CACHE.get()
    eligible = local is not None and path.suffix.lower() in {".parquet", ".zip"}
    if eligible and not local["strict"]:
        entry = local["entries"].get(str(path))
        if (isinstance(entry, dict) and entry.get("identity") == list(key)
                and is_sha256(entry.get("sha256"))):
            local["persistent_hits"] += 1
            if progress is not None:
                progress(before.st_size, before.st_size)
            return entry["sha256"]
    with _CACHE_LOCK:
        cached = _CACHE.get(key)
    if cached is not None:
        if eligible:
            local["entries"][str(path)] = {"identity": list(key), "sha256": cached}
        if progress is not None:
            progress(before.st_size, before.st_size)
        return cached
    digest = hashlib.sha256()
    done = 0
    next_progress = 64 * 1024 * 1024
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            digest.update(block)
            done += len(block)
            if progress is not None and (done >= next_progress or done == before.st_size):
                progress(done, before.st_size)
                next_progress = done + 64 * 1024 * 1024
    if key != file_stat_identity(path):
        raise RuntimeError(f"file changed while hashing: {path}")
    value = digest.hexdigest()
    with _CACHE_LOCK:
        _CACHE[key] = value
    if eligible:
        local["entries"][str(path)] = {"identity": list(key), "sha256": value}
        local["hashed_files"] += 1
        local["hashed_bytes"] += done
    return value


def sha256_files(paths: Iterable[Path], *, workers: int = 1) -> dict[Path, str]:
    """Hash unique files concurrently and return deterministic input order."""
    unique = list(dict.fromkeys(Path(path) for path in paths))
    if workers <= 1 or len(unique) <= 1:
        return {path: sha256_file(path) for path in unique}
    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        return dict(zip(unique, executor.map(sha256_file, unique)))


def verify_sha256_files(
    expected: Mapping[Path, str], *, workers: int = 1,
) -> dict[Path, str]:
    """Hash and verify a path->digest set, reporting every mismatch together."""
    normalized: dict[Path, str] = {}
    for raw_path, raw_digest in expected.items():
        path = Path(raw_path)
        digest = str(raw_digest).strip().lower()
        if not is_sha256(digest):
            raise ValueError(f"invalid expected SHA-256 for {path}: {raw_digest!r}")
        normalized[path] = digest
    actual = sha256_files(normalized, workers=workers)
    mismatches = [
        f"{path}: expected {normalized[path]}, found {digest}"
        for path, digest in actual.items() if digest != normalized[path]
    ]
    if mismatches:
        raise ValueError("SHA-256 verification failed:\n" + "\n".join(mismatches))
    return actual


def clear_sha256_cache() -> None:
    with _CACHE_LOCK:
        _CACHE.clear()


def _expectations(values: list[str]) -> dict[Path, str]:
    result: dict[Path, str] = {}
    for value in values:
        path, separator, digest = value.rpartition("=")
        if not separator or not path:
            raise ValueError(f"expected PATH=SHA256, got {value!r}")
        result[Path(path)] = digest
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=1)
    subparsers = parser.add_subparsers(dest="command", required=True)
    hash_parser = subparsers.add_parser("hash", help="Hash one or more files.")
    hash_parser.add_argument("paths", nargs="+", type=Path)
    verify_parser = subparsers.add_parser("verify", help="Verify PATH=SHA256 expectations.")
    verify_parser.add_argument("expectations", nargs="+")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    if args.command == "hash":
        results = sha256_files(args.paths, workers=args.workers)
    else:
        results = verify_sha256_files(_expectations(args.expectations), workers=args.workers)
    print(json.dumps({
        "status": "PASS",
        "operation": args.command,
        "artifacts": [
            {"path": str(path.resolve()), "sha256": digest}
            for path, digest in results.items()
        ],
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
