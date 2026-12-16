import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mapmover.runtime.nws_bulletins import MAX_PRODUCTS, MAX_TEXT_BYTES, read_bulletins

FIRST = "200612311941-PAFC-WWAK41-WSWAER"
LAST = "200701010001-KBOU-WUUS55-SVRBOU"
MISSING = "200701010002-KBOU-WUUS55-SVRBOU"
UNKNOWN = "200701010003-KBOU-WUUS55-SVRBOU"
TEXT = "a" * (MAX_TEXT_BYTES - 1) + "🌦" + "é" * MAX_TEXT_BYTES
ANNUAL = "yearly/2007_finished.parquet"


def _write_index(root, records):
    pq.write_table(pa.Table.from_pylist(records), root / "text_hydration/bulletin_index.parquet")


@pytest.fixture
def archive(tmp_path):
    folder = tmp_path / "text_hydration"
    (folder / "yearly").mkdir(parents=True)
    data = [
        dict(product_id=FIRST, fetch_status="ok", raw_text=TEXT),
        dict(product_id=MISSING, fetch_status="error:HTTPError", raw_text="never return this"),
    ]
    data.extend(dict(product_id="unindexed", fetch_status="ok", raw_text="unused") for _ in range(512))
    data.append(dict(product_id=LAST, fetch_status="ok", raw_text="Last record"))
    pq.write_table(pa.Table.from_pylist(data), folder / ANNUAL, row_group_size=300)
    records = [
        dict(product_id=FIRST, file=ANNUAL, row_index=0, fetch_status="ok"),
        dict(product_id=LAST, file=ANNUAL, row_index=len(data)-1, fetch_status="ok"),
        dict(product_id=MISSING, file=ANNUAL, row_index=1, fetch_status="upstream_404"),
    ]
    _write_index(tmp_path, records)
    return tmp_path, records


def test_cross_year_and_late_group_in_request_order(archive):
    root, _ = archive
    ids = [LAST, UNKNOWN, FIRST, MISSING]
    rows = read_bulletins(root, ids)
    assert [r["product_id"] for r in rows] == ids
    assert [r["status"] for r in rows] == ["original", "unknown", "original", "upstream_404"]
    assert rows[0]["raw_text"] == "Last record"
    assert rows[0]["next_offset"] is None
    for unavailable in (rows[1], rows[3]):
        assert unavailable["raw_text"] is None
        assert unavailable["next_offset"] is None
        assert not unavailable["truncated"]


def test_hosted_pages_use_active_index_and_only_the_indexed_year(archive, monkeypatch):
    from mapmover.runtime import nws_archive, nws_bulletins, published_artifacts

    source, records = archive
    root = source / "missing-local-data"
    calls = []

    def resolve(path, *, data_root, lane, max_bytes):
        assert lane == "active"
        relative = path.relative_to(root / "text_hydration").as_posix()
        calls.append((relative, max_bytes))
        return str(source / "text_hydration" / relative)

    monkeypatch.setattr(nws_archive, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(nws_bulletins, "is_cloud_mode", lambda: True)
    monkeypatch.setattr(published_artifacts, "resolve_data_artifact_uri", resolve)
    first, last, unknown, missing = read_bulletins(root, [FIRST, LAST, UNKNOWN, MISSING])
    assert first["next_offset"] == MAX_TEXT_BYTES - 1
    assert last["raw_text"] == "Last record"
    assert (unknown["status"], missing["status"]) == ("unknown", "upstream_404")
    assert calls == [("bulletin_index.parquet", 32 * 1024 * 1024), (ANNUAL, 0)]
    second, = read_bulletins(root, [FIRST], offset=first["next_offset"])
    assert TEXT.startswith(first["raw_text"] + second["raw_text"])
    _write_index(source, [{**records[0], "row_index": 514}])
    with pytest.raises(OSError, match="disagree"):
        read_bulletins(root, [FIRST])


def test_pages_are_byte_bounded_and_lossless(archive):
    root, _ = archive
    offset = 0
    pieces = []
    while offset is not None:
        page, = read_bulletins(root, [FIRST], offset=offset)
        assert 0 < len(page["raw_text"].encode("utf-8")) <= MAX_TEXT_BYTES
        assert page["total_chars"] == len(TEXT)
        assert page["offset"] == offset
        pieces.append(page["raw_text"])
        offset = page["next_offset"]
        assert page["truncated"] == (offset is not None)
        assert len(pieces) <= 4
    assert "".join(pieces) == TEXT


@pytest.mark.parametrize("ids", [None, FIRST, [], [1], [FIRST, FIRST], ["../bad"],
                                 [f"20070101000{i}-ABCD" for i in range(MAX_PRODUCTS + 1)]])
def test_bad_ids_fail_before_io(tmp_path, ids):
    with pytest.raises(ValueError):
        read_bulletins(tmp_path, ids)


@pytest.mark.parametrize("offset", [-1, True, 1.0, "1"])
def test_bad_offset_fails_before_io(tmp_path, offset):
    with pytest.raises(ValueError):
        read_bulletins(tmp_path, [FIRST], offset=offset)


@pytest.mark.parametrize("bad", [
    {"file": "../yearly/2007_finished.parquet"},
    {"file": "yearly/2007_finished.parquet/other"},
    {"row_index": -1}, {"row_index": 1}, {"row_index": 9000},
    {"fetch_status": "upstream_404"}, {"fetch_status": "pending"},
])
def test_malformed_or_inconsistent_index_fails_closed(archive, bad):
    root, records = archive
    _write_index(root, [{**records[0], **bad}])
    with pytest.raises(OSError):
        read_bulletins(root, [FIRST])


def test_duplicate_id_and_aliased_row_are_rejected(archive):
    root, records = archive
    for second in (records[0], {**records[1], "row_index": 0}):
        _write_index(root, [records[0], second])
        with pytest.raises(OSError):
            read_bulletins(root, [FIRST, LAST])
