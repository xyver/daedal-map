"""Verified release discovery and download for the Windows launcher."""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
import sys

PUBLIC_ROOT = Path(__file__).resolve().parents[2]
if not getattr(sys, "frozen", False) and str(PUBLIC_ROOT) not in sys.path:
    sys.path.insert(0, str(PUBLIC_ROOT))
from release_kit.verify import ReleaseCheckError, verify_release_metadata, verify_release_payload

# PyInstaller includes this same program.json beside the frozen module.
LAUNCHER_VERSION = json.loads(Path(__file__).with_name("program.json").read_bytes())["version"]
HTTP_USER_AGENT = f"DaedalMapLauncher/{LAUNCHER_VERSION} (+https://daedalmap.com)"
PRODUCT = "daedalmap-launcher"
PLATFORM = "windows-x86_64"
CHANNEL = "stable"
PUBLIC_BASE_URL = "https://downloads.daedalmap.com"
RELEASE_PREFIX = f"downloadable/software/{PRODUCT}/{CHANNEL}"


class LauncherReleaseError(ValueError):
    pass


def is_newer_version(available: str, installed: str = LAUNCHER_VERSION) -> bool:
    pattern = r"(\d+)\.(\d+)\.(\d+)"
    next_match = re.fullmatch(pattern, available)
    local_match = re.fullmatch(pattern, installed)
    return bool(next_match and local_match and
                tuple(map(int, next_match.groups())) > tuple(map(int, local_match.groups())))


def _origin(url: str) -> str:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"https", "http"} or not parsed.netloc or parsed.username or parsed.password:
        raise LauncherReleaseError("Launcher release URL is invalid")
    return f"{parsed.scheme}://{parsed.netloc}"


def _same_origin(url: str, base_url: str) -> str:
    if _origin(url) != _origin(base_url):
        raise LauncherReleaseError("Launcher release URL changed origin")
    return url


def _read(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": HTTP_USER_AGENT})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read(1024 * 1024 + 1)


def current_url(base_url: str = PUBLIC_BASE_URL) -> str:
    return f"{base_url.rstrip('/')}/{RELEASE_PREFIX}/current.json"


def check_release(base_url: str = PUBLIC_BASE_URL) -> dict:
    """Return the verified current release; a missing pointer means no release yet."""
    base_url = base_url.rstrip("/")
    if _origin(base_url) != "https://downloads.daedalmap.com" and os.environ.get("DAEDALMAP_LAUNCHER_DEV") != "1":
        raise LauncherReleaseError("Launcher release origin must be downloads.daedalmap.com")
    pointer_raw = _read(current_url(base_url))
    if len(pointer_raw) > 1024 * 1024:
        raise LauncherReleaseError("Launcher release pointer is too large")
    try:
        pointer = json.loads(pointer_raw)
        manifest_name = str(pointer["manifest"])
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*/manifest\.json", manifest_name):
            raise ValueError("invalid manifest path")
    except (ValueError, KeyError) as exc:
        raise LauncherReleaseError(f"Launcher release pointer is invalid: {exc}") from exc
    manifest_url = _same_origin(f"{base_url}/{RELEASE_PREFIX}/{manifest_name}", base_url)
    manifest_raw = _read(manifest_url)
    try:
        pointer, manifest = verify_release_metadata(pointer_raw, manifest_raw)
    except ReleaseCheckError as exc:
        raise LauncherReleaseError("Launcher release metadata failed: " + "; ".join(exc.issues)) from exc
    if manifest["package_id"] != PRODUCT or manifest["profile"] != "program" or manifest["channel"] != CHANNEL:
        raise LauncherReleaseError("Launcher release has the wrong identity")
    artifact = manifest["artifact"]
    artifact_url = _same_origin(f"{base_url}/{RELEASE_PREFIX}/{manifest['version']}/{artifact['filename']}", base_url)
    manifest["artifact"] = dict(artifact, download_url=artifact_url)
    manifest["_pointer_bytes"] = pointer_raw
    manifest["_manifest_bytes"] = manifest_raw
    return manifest


def download_release(manifest: dict, destination: Path) -> Path:
    """Download into a staging file and activate only after size and hash match."""
    artifact = manifest["artifact"]
    filename = artifact["filename"]
    target = destination / filename
    destination.mkdir(parents=True, exist_ok=True)
    pending = destination / f".{filename}.{uuid.uuid4().hex}.tmp"
    digest = hashlib.sha256()
    size = 0
    try:
        request = urllib.request.Request(artifact["download_url"], headers={"User-Agent": HTTP_USER_AGENT})
        with urllib.request.urlopen(request, timeout=60) as response, pending.open("wb") as output:
            while chunk := response.read(1024 * 1024):
                size += len(chunk)
                if size > artifact["size_bytes"]:
                    raise LauncherReleaseError("Launcher download exceeds its release size")
                digest.update(chunk)
                output.write(chunk)
        if size != artifact["size_bytes"] or digest.hexdigest() != artifact["sha256"]:
            raise LauncherReleaseError("Launcher download checksum or size mismatch")
        try:
            verify_release_payload(manifest["_pointer_bytes"], manifest["_manifest_bytes"], pending)
        except ReleaseCheckError as exc:
            raise LauncherReleaseError("Launcher download failed package verification: " + "; ".join(exc.issues)) from exc
        pending.replace(target)
    finally:
        pending.unlink(missing_ok=True)
    return target
