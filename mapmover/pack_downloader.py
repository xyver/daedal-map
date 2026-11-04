"""
Pack artifact staging/downloader helpers.

This module downloads or copies a staged pack artifact into CACHE_DIR so the
runtime can verify it and then install it through the manifest-driven path.

Supported remote formats:
- legacy manifest + per-file data/ staging
- unified geometry contract:
  - current.json -> country releases/<version>/manifest.json -> selected edition -> ZIP
- legacy stable downloadable contract (non-geometry packs only):
  - current.json -> version.json -> pack.zip
"""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
from pathlib import Path
from urllib.parse import urlparse

import requests

from .paths import CACHE_DIR, ensure_dir


logger = logging.getLogger("mapmover")

PACK_STAGING_ROOT = CACHE_DIR / "pack-staging"


def _looks_like_url(value: str) -> bool:
    parsed = urlparse(value)
    return parsed.scheme in {"http", "https", "file"}


def _resolve_local_source(ref: str) -> Path:
    parsed = urlparse(ref)
    if parsed.scheme == "file":
        return Path(parsed.path)
    return Path(ref)


def _download_to_path(source: str, dest: Path) -> None:
    ensure_dir(dest.parent)
    if _looks_like_url(source):
        parsed = urlparse(source)
        if parsed.scheme == "file":
            shutil.copy2(_resolve_local_source(source), dest)
            return
        with requests.get(source, stream=True, timeout=120) as response:
            response.raise_for_status()
            with dest.open("wb") as fh:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        fh.write(chunk)
        return
    shutil.copy2(_resolve_local_source(source), dest)


def _load_json_from_ref(ref: str, expected_sha256: str | None = None) -> dict:
    if _looks_like_url(ref) and urlparse(ref).scheme in {"http", "https"}:
        response = requests.get(ref, timeout=60)
        response.raise_for_status()
        payload = response.content
    else:
        payload = _resolve_local_source(ref).read_bytes()
    if expected_sha256 and hashlib.sha256(payload).hexdigest() != expected_sha256.lower():
        raise RuntimeError(f"Release manifest hash mismatch: {ref}")
    data = json.loads(payload.decode("utf-8"))
    return data if isinstance(data, dict) else {}


