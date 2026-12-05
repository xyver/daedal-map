"""
Shared pack artifact helpers.

Stdlib-only utilities shared by pack_manager and pack_downloader:
- safe_extract_zip: zip extraction with path traversal guards
"""

from __future__ import annotations

import zipfile
from pathlib import Path

from release_kit.archive_members import validated_zip_files


def safe_extract_zip(zip_path: Path, dest_dir: Path) -> None:
    """
    Extract a zip archive after rejecting unsafe member names.

    Rejects absolute member paths, drive-qualified paths, parent-directory
    (..) components, and any member that would resolve outside dest_dir.
    """
    dest_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as archive:
        try:
            validated_zip_files(archive, dest_dir)
        except ValueError as exc:
            raise RuntimeError(str(exc)) from exc
        archive.extractall(dest_dir)
