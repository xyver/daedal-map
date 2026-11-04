"""Write files through a temporary sibling and replace the target in one step.

A reader never sees a half-written file: output goes to a temporary path in
the target's folder, and only a complete write replaces the target. A failed
write removes the temporary file and leaves any existing target unchanged.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


def _replace(temporary: Path, path: Path, attempts: int) -> None:
    for attempt in range(attempts):
        try:
            os.replace(temporary, path)
            return
        except PermissionError:
            # Windows refuses the replace while another process holds the
            # target open; retry briefly before failing.
            if attempt + 1 == attempts:
                raise
            time.sleep(min(0.1 * 2 ** attempt, 1.0))


@contextmanager
def atomic_path(path: Path, *, replace_attempts: int = 1) -> Iterator[Path]:
    """Yield a temporary path; replace ``path`` with it if the block succeeds."""
    if replace_attempts < 1:
        raise ValueError("replace_attempts must be positive")
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, name = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".", suffix=".tmp")
    os.close(handle)
    temporary = Path(name)
    try:
        yield temporary
        _replace(temporary, path, replace_attempts)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def write_bytes_atomic(path: Path, data: bytes, *, replace_attempts: int = 1) -> None:
    with atomic_path(path, replace_attempts=replace_attempts) as temporary:
        temporary.write_bytes(data)


def write_json_atomic(path: Path, payload: Any, *, replace_attempts: int = 1) -> None:
    """Write indented ASCII JSON with LF line endings."""
    text = json.dumps(payload, indent=2, ensure_ascii=True) + "\n"
    write_bytes_atomic(path, text.encode("ascii"), replace_attempts=replace_attempts)
