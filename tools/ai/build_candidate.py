"""Build a local AI Software candidate; this command never publishes."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

from release_kit.build import write_release


PRODUCT = "daedalmap-ai"
PACKAGE_FILES = ("__init__.py", "extension.json", "provider.py", "transport.py", "secrets.py", "cli.py", "README.md")


def build_candidate(output_root: Path, version: str, *, source_dir: Path | None = None,
                    local_base_url: str = "http://127.0.0.1:8765") -> dict:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", version):
        raise ValueError("Invalid AI candidate version")
    if not re.fullmatch(r"http://127\.0\.0\.1:\d+", local_base_url):
        raise ValueError("Local AI candidates require a loopback HTTP origin")
    source_dir = (source_dir or Path(__file__).resolve().parent).resolve()
    extension = json.loads((source_dir / "extension.json").read_text(encoding="utf-8"))
    if extension.get("product") != PRODUCT or extension.get("mapping_interface") != 1:
        raise ValueError("AI extension manifest is incompatible with Mapping interface 1")
    output_root = output_root.resolve()
    package_root = output_root / "downloadable" / "software" / PRODUCT
    release_dir = package_root / "stable" / version
    if release_dir.exists():
        raise FileExistsError(f"Candidate version already exists: {release_dir}")
    files = {f"ai/{name}": (source_dir / name).read_bytes() for name in PACKAGE_FILES}
    files["requirements.txt"] = (source_dir / "requirements.txt").read_bytes()
    files["program.json"] = (json.dumps({
        "schema_version": "1.0.0", "product": PRODUCT, "title": "DaedalMap AI",
        "version": version, "kind": "map_extension",
        "extends": {"product": "daedalmap-mapping", "interface": 1},
        "runtime": {"type": "shared_python", "requirements": "requirements.txt"},
        "uses": {"data_packs": False, "geometry": False},
    }, indent=2) + "\n").encode("utf-8")
    files["CHANGELOG.md"] = f"# DaedalMap AI changelog\n\n## {version}\n\n- Local AI candidate for Mapping interface 1.\n".encode("utf-8")
    paths = write_release(files, package_root, package_id=PRODUCT, profile="program",
                          version=version, channel="stable")
    manifest = json.loads(paths["manifest"].read_text(encoding="utf-8"))
    artifact = paths["artifact"]
    return {"artifact": str(artifact), "manifest": str(paths["manifest"]),
            "pointer": str(paths["pointer"]),
            "sha256": manifest["artifact"]["sha256"], "size_bytes": artifact.stat().st_size}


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
