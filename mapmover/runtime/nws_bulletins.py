"""Bounded, exact bulletin retrieval from an installed NWS source directory."""
from collections import defaultdict
from pathlib import Path
import re

import duckdb

from mapmover.duckdb_helpers import build_guarded_connection, is_cloud_mode
from .nws_archive import archive_uri

MAX_PRODUCTS = 5
MAX_TEXT_BYTES = 16 * 1024
# A few early IEM IDs use the literal mixed-case suffix "-None".
_PRODUCT = re.compile(r"[0-9]{12}-[A-Za-z0-9-]{1,64}")
_ANNUAL = re.compile(r"yearly/[0-9]{4}_finished\.parquet")


def _member(root: Path, name: str) -> str:
    path = root / "text_hydration" / name
    if is_cloud_mode():
        return archive_uri(path)
    path = path.resolve(strict=True)
    if not path.is_relative_to(root) or not path.is_file():
        raise OSError("Invalid NWS bulletin member")
    return str(path)


def _lookup(db, root, product_ids):
    path = _member(root, "bulletin_index.parquet")
    placeholders = ", ".join("?" for _ in product_ids)
    rows = db.execute(f"""
        select product_id, file, row_index, fetch_status from read_parquet(?)
        where product_id in ({placeholders}) limit ?
    """, [path, *product_ids, len(product_ids) + 1]).fetchall()
    files = defaultdict(dict)
    seen = set()
    for pid, name, index, status in rows:
        if (pid in seen or not isinstance(name, str) or not _ANNUAL.fullmatch(name)
                or type(index) is not int or index < 0 or index in files[name]
                or status not in ("ok", "upstream_404")):
            raise OSError("Invalid NWS bulletin index")
        files[name][index] = (pid, status)
        seen.add(pid)
    return files


def _read_year(db, path, targets):
    # Filter on physical file ordinals to prune unrelated annual row groups.
    # The index year can differ from the UTC year encoded in a product ID.
    placeholders = ", ".join("?" for _ in targets)
    rows = db.execute(f"""
        select file_row_number, product_id, fetch_status, raw_text
        from read_parquet(?, file_row_number=true)
        where file_row_number in ({placeholders})
    """, [path, *targets]).fetchall()
    for index, pid, status, text in rows:
        expected_pid, expected_status = targets.pop(index)
        missing = expected_status == "upstream_404"
        if pid != expected_pid or status != ("error:HTTPError" if missing else "ok"):
            raise OSError("NWS bulletin index and annual record disagree")
        if not missing and (not isinstance(text, str) or not text):
            raise OSError("NWS bulletin text missing from indexed record")
        yield pid, None if missing else text
    if targets:
        raise OSError("NWS bulletin row beyond end of file")


def _page(pid, status, text, offset):
    chunk = None
    next_offset = None
    if text is not None:
        # Offsets count Unicode characters. Discard only an incomplete final code
        # point from the byte-limited slice and resume at that character.
        data = text[offset:offset + MAX_TEXT_BYTES].encode("utf-8")
        chunk = data[:MAX_TEXT_BYTES].decode("utf-8", errors="ignore")
        if offset + len(chunk) < len(text):
            next_offset = offset + len(chunk)
    return dict(product_id=pid, status=status, raw_text=chunk, offset=offset,
                total_chars=len(text) if text is not None else None,
                next_offset=next_offset, truncated=next_offset is not None)


def validate_request(product_ids, offset):
    if (not isinstance(product_ids, list) or not 1 <= len(product_ids) <= MAX_PRODUCTS
            or not all(isinstance(pid, str) and _PRODUCT.fullmatch(pid) for pid in product_ids)
            or len(set(product_ids)) != len(product_ids)):
        raise ValueError(f"Request 1 to {MAX_PRODUCTS} unique, exact NWS product IDs")
    if type(offset) is not int or offset < 0:
        raise ValueError("Bulletin offset must be a nonnegative character index")


def read_bulletins(root: Path, product_ids: list[str], *, offset: int = 0) -> list[dict]:
    """Read one page per exact ID in input order using the indexed file year.

    Resume an individual product with its character next_offset.
    """
    validate_request(product_ids, offset)
    root = Path(root) if is_cloud_mode() else Path(root).resolve(strict=True)
    pages = {}
    try:
        with build_guarded_connection() as db:
            for name, targets in _lookup(db, root, product_ids).items():
                for pid, text in _read_year(db, _member(root, name), targets):
                    status = "original" if text is not None else "upstream_404"
                    pages[pid] = _page(pid, status, text, offset)
    except (duckdb.Error, KeyError) as error:
        raise OSError("Unreadable NWS bulletin archive") from error
    return [pages[pid] if pid in pages else _page(pid, "unknown", None, offset) for pid in product_ids]
