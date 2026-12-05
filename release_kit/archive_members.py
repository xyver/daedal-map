"""Common ZIP member validation for runtime and Launcher installs."""

from __future__ import annotations

from pathlib import Path, PurePosixPath
from zipfile import ZipFile


def validated_zip_files(archive: ZipFile, destination: Path) -> set[str]:
    """Reject traversal and file-name collisions before extracting any member."""
    root = destination.resolve()
    files: set[str] = set()
    folded: set[str] = set()
    for member in archive.infolist():
        name = member.filename.replace("\\", "/")
        raw_parts = name.rstrip("/").split("/")
        pure = PurePosixPath(name)
        if (
            not name or pure.is_absolute() or pure.drive
            or (len(name) > 1 and name[1] == ":")
            or any(part in {"", ".", ".."} for part in raw_parts)
        ):
            raise ValueError(f"Unsafe ZIP member: {member.filename}")
        target = root.joinpath(*pure.parts).resolve()
        if not target.is_relative_to(root):
            raise ValueError(f"Unsafe ZIP member: {member.filename}")
        if member.is_dir():
            continue
        normalized = pure.as_posix()
        if normalized in files or normalized.casefold() in folded:
            raise ValueError(f"Duplicate or case-colliding ZIP member: {member.filename}")
        files.add(normalized)
        folded.add(normalized.casefold())
    return files
