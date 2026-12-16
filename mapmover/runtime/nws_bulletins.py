"""Bounded, exact bulletin retrieval from an installed NWS source directory."""
from collections import defaultdict
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

MAX_PRODUCTS = 5
MAX_TEXT_BYTES = 16 * 1024
# A few early IEM IDs use the literal mixed-case suffix "-None".
_PRODUCT = re.compile(r"[0-9]{12}-[A-Za-z0-9-]{1,64}")
_ANNUAL = re.compile(r"yearly/[0-9]{4}_finished\.parquet")


def _member(root: Path, name: str) -> Path:
    path = (root / "text_hydration" / name).resolve(strict=True)
    if not path.is_relative_to(root) or not path.is_file():
        raise OSError("Invalid NWS bulletin member")
    return path


def _lookup(root, product_ids):
    table = ds.dataset(str(_member(root, "bulletin_index.parquet")), format="parquet")
    matches = {}
    for batch in table.to_batches(
        columns=["product_id", "file", "row_index", "fetch_status"],
        filter=ds.field("product_id").isin(product_ids),
        batch_size=8192, batch_readahead=0, fragment_readahead=0, use_threads=False,
    ):
        for row in batch.to_pylist():
            pid, name, index = row["product_id"], row["file"], row["row_index"]
            if (pid in matches or not isinstance(name, str) or not _ANNUAL.fullmatch(name)
                    or type(index) is not int or index < 0
                    or row["fetch_status"] not in ("ok", "upstream_404")):
                raise OSError("Invalid NWS bulletin index")
            matches[pid] = row
    return matches


def _read_year(path, targets):
    # Row offsets are file-relative. Some older annual files have just one
    # very large row group. Stream it once, stopping at the final requested ID.
    with pq.ParquetFile(path) as reader:
        cursor = 0
        for group in range(reader.num_row_groups):
            end = cursor + reader.metadata.row_group(group).num_rows
            if not any(index < end for index in targets):
                cursor = end
                continue
            for batch in reader.iter_batches(
                row_groups=[group], columns=["product_id", "fetch_status", "raw_text"],
                batch_size=256, use_threads=False,
            ):
                for index in list(targets):
                    local = index - cursor
                    if not 0 <= local < batch.num_rows:
                        continue
                    expected = targets.pop(index)
                    pid = batch.column("product_id")[local].as_py()
                    status = batch.column("fetch_status")[local].as_py()
                    missing = expected["fetch_status"] == "upstream_404"
                    if pid != expected["product_id"] or status != ("error:HTTPError" if missing else "ok"):
                        raise OSError("NWS bulletin index and annual record disagree")
                    text = None if missing else batch.column("raw_text")[local].as_py()
                    if not missing and (not isinstance(text, str) or not text):
                        raise OSError("NWS bulletin text missing from indexed record")
                    yield pid, text
                if not targets:
                    return
                cursor += batch.num_rows
                if min(targets) >= end:
                    break
            cursor = end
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
    root = Path(root).resolve(strict=True)
    try:
        files = defaultdict(dict)
        for record in _lookup(root, product_ids).values():
            targets = files[record["file"]]
            if record["row_index"] in targets:
                raise OSError("Duplicate NWS bulletin row reference")
            targets[record["row_index"]] = record
        pages = {}
        for name, targets in files.items():
            for pid, text in _read_year(_member(root, name), targets):
                pages[pid] = _page(pid, "original" if text is not None else "upstream_404", text, offset)
    except (pa.ArrowException, KeyError) as error:
        raise OSError("Unreadable NWS bulletin archive") from error
    return [pages[pid] if pid in pages else _page(pid, "unknown", None, offset) for pid in product_ids]
