"""Build a local AI Software candidate; this command never publishes."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import zipfile
from datetime import datetime, timezone
from pathlib import Path


PRODUCT = "daedalmap-ai"
PACKAGE_FILES = ("__init__.py", "extension.json", "provider.py", "transport.py", "secrets.py", "cli.py", "README.md")


def build_candidate(output_root: Path, version: str, *, source_dir: Path | None = None,
                    local_base_url: str = "http://127.0.0.1:8765") -> dict:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", version):
        raise ValueError("Invalid AI candidate version")
    if not re.fullmatch(r"http://127\.0\.0\.1:\d+", local_base_url):
        raise ValueError("Local AI candidates require a loopback HTTP origin")
    source_dir = (source_dir or Path(__file__).resolve().parent).resolve()
    manifest = json.loads((source_dir / "extension.json").read_text(encoding="utf-8"))
    if manifest.get("product") != PRODUCT or manifest.get("mapping_interface") != 1:
        raise ValueError("AI extension manifest is incompatible with Mapping interface 1")
    output_root = output_root.resolve()
    release_dir = output_root / "downloadable" / "software" / PRODUCT / "stable" / version
    lane_dir = release_dir.parent
    if release_dir.exists():
        raise FileExistsError(f"Candidate version already exists: {release_dir}")
    release_dir.mkdir(parents=True)
    artifact = release_dir / f"{PRODUCT}-{version}-windows-x64.zip"
    with zipfile.ZipFile(artifact, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name in PACKAGE_FILES:
            archive.write(source_dir / name, f"ai/{name}")
        archive.write(source_dir / "requirements.txt", "requirements.txt")
    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    built_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    release = {
        "schema_version": "1.0", "artifact_type": "software_runtime",
        "product": PRODUCT, "channel": "stable", "version": version,
        "built_at": built_at, "mapping_interface": 1, "optional_mapping": False,
        "provider_capabilities": manifest["provider_capabilities"],
        "artifact": {"filename": artifact.name,
                     "download_url": f"{local_base_url}/downloadable/software/{PRODUCT}/stable/{version}/{artifact.name}",
                     "sha256": digest,
                     "size_bytes": artifact.stat().st_size},
    }
    release_path = release_dir / "manifest.json"
    release_path.write_text(json.dumps(release, indent=2) + "\n", encoding="utf-8")
    pointer = {"schema_version": "1.0", "artifact_type": "software_runtime_pointer",
               "product": PRODUCT, "channel": "stable", "current_version": version,
               "release_manifest": f"{version}/manifest.json",
               "release_manifest_sha256": hashlib.sha256(release_path.read_bytes()).hexdigest(),
               "updated_at": built_at}
    (lane_dir / "current.json").write_text(json.dumps(pointer, indent=2) + "\n", encoding="utf-8")
    return {"artifact": str(artifact), "manifest": str(release_path),
            "pointer": str(lane_dir / "current.json"), "sha256": digest,
            "size_bytes": artifact.stat().st_size}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--local-base-url", default="http://127.0.0.1:8765")
    args = parser.parse_args()
    print(json.dumps(build_candidate(args.output_root, args.version,
                                     local_base_url=args.local_base_url), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
