"""Regression tests tái hiện các bug trong adapters.py.

Mỗi test assert hành vi MONG MUỐN → hiện tại FAIL (đỏ).
Sau khi sửa adapter, toàn bộ file phải xanh.
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path

import pytest

from travel_intelligence.ingestion import adapters
from travel_intelligence.ingestion.adapters import (
    adapt_foody,
    adapt_tiktok,
    adapt_tripadvisor,
)


@pytest.fixture
def snapshot(tmp_path):
    """Ghi list[dict] ra file JSON, trả về Path."""

    def _write(name: str, records: list[dict]) -> Path:
        path = tmp_path / name
        path.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
        return path

    return _write


# ---------------------------------------------------------------------------
# BUG-1: một record "độc" làm sập cả batch (rfc8785 raise giữa chừng)
# ---------------------------------------------------------------------------


def test_bug01_nan_mot_record_khong_duoc_lam_sap_ca_batch(snapshot):
    # json.dumps mặc định ghi float('nan') thành literal NaN — json.loads đọc lại được
    records = [
        {"name": "Quán A", "rating_avg": 5.0},
        {"name": "Quán B", "rating_avg": float("nan")},
        {"name": "Quán C", "rating_avg": 4.2},
    ]
    try:
        result = adapt_foody(snapshot("foody.json", records))
    except Exception as exc:
        pytest.fail(f"BUG-1: adapter crash thay vì reject record #1: {exc!r}")

    assert result.accepted_records == 2
    assert result.rejected_records == 1
    assert any(e.record_position == 1 for e in result.errors)


def test_bug01_int_vuot_2_53_khong_duoc_lam_sap_batch(snapshot):
    # author_id 19 chữ số > 2^53 - 1 → rfc8785 từ chối serialize
    records = [
        {"video_id": "v1", "comments": [], "author_id": 7_300_000_000_000_000_001},
        {"video_id": "v2", "comments": []},
    ]
    try:
        result = adapt_tiktok(snapshot("tiktok.json", records))
    except Exception as exc:
        pytest.fail(f"BUG-1: cả batch crash vì int ngoài dải an toàn: {exc!r}")

    assert result.accepted_records == 1
    assert result.rejected_records == 1


# ---------------------------------------------------------------------------
# BUG-2: rejected_records đếm theo issue, không theo record
# (monkeypatch identity để mô phỏng contract mở rộng trong tương lai)
# ---------------------------------------------------------------------------


def test_bug02_rejected_dem_theo_record_khong_theo_issue(snapshot, monkeypatch):
    def identity_nhieu_issue(record, position):
        if record["record_id"] == "bad":
            return None, [
                adapters.ValidationIssue("invalid_record_id", "lỗi 1", position),
                adapters.ValidationIssue("invalid_source_url", "lỗi 2", position),
            ]
        return record["record_id"], []

    monkeypatch.setattr(adapters, "_tripadvisor_identity", identity_nhieu_issue)
    records = [
        {"record_id": "r1", "source_url": "https://x", "reviews": []},
        {"record_id": "bad", "source_url": "https://x", "reviews": []},
        {"record_id": "r2", "source_url": "https://x", "reviews": []},
    ]
    result = adapt_tripadvisor(snapshot("ta.json", records))

    # 1 record bị reject dù sinh 2 issues → hiện tại 2 + 2 = 4 ≠ 3
    assert result.accepted_records + result.rejected_records == result.input_records
    assert result.rejected_records == 1


def test_bug02_identity_none_khong_issue_phai_ghi_error(snapshot, monkeypatch):
    def identity_am_tham(record, position):
        if record["record_id"] == "ghost":
            return None, []  # nhánh validate_identity_first drop không dấu vết
        return record["record_id"], []

    monkeypatch.setattr(adapters, "_tripadvisor_identity", identity_am_tham)
    records = [
        {"record_id": "ghost", "source_url": "https://x", "reviews": []},
        {"record_id": "r1", "source_url": "https://x", "reviews": []},
    ]
    result = adapt_tripadvisor(snapshot("ta.json", records))

    # hiện tại: input=2, accepted=1, rejected=0 → record "bốc hơi"
    assert result.accepted_records + result.rejected_records == result.input_records
    assert any(e.record_position == 0 for e in result.errors)


# ---------------------------------------------------------------------------
# BUG-3: source_uri / source_collected_at_raw nhận int dù khai báo str | None
# ---------------------------------------------------------------------------


def test_bug03_source_uri_phai_la_str_hoac_none(snapshot):
    records = [{"name": "Phở Thìn", "source_url": 12345}]
    row = adapt_foody(snapshot("foody.json", records)).rows[0]
    assert row.source_uri is None or isinstance(row.source_uri, str), (
        f"source_uri={row.source_uri!r} ({type(row.source_uri).__name__}) "
        "→ Spark StringType sẽ TypeError khi createDataFrame"
    )


def test_bug03_collected_at_raw_phai_la_str_hoac_none(snapshot):
    records = [{"name": "Phở Thìn", "crawl_time": 1_732_320_000}]  # epoch int
    row = adapt_foody(snapshot("foody.json", records)).rows[0]
    assert row.source_collected_at_raw is None or isinstance(
        row.source_collected_at_raw, str
    )


# ---------------------------------------------------------------------------
# BUG-4: naive datetime bị diễn giải theo timezone máy
# ---------------------------------------------------------------------------


@pytest.fixture
def tz_ho_chi_minh(monkeypatch):
    """Ép TZ để test fail deterministic trên mọi máy (Linux/macOS)."""
    monkeypatch.setenv("TZ", "Asia/Ho_Chi_Minh")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def test_bug04_naive_datetime_phai_duoc_hieu_la_utc(snapshot, tz_ho_chi_minh):
    records = [{"record_id": "r1", "source_url": "https://x", "reviews": []}]
    result = adapt_tripadvisor(
        snapshot("ta.json", records),
        ingested_at=datetime(2026, 11, 23, 8, 0, 0),  # naive, ý là 08:00 UTC
    )
    # máy TZ=UTC+7 hiện cho ra 01:00:00Z → lệch 7 tiếng
    assert result.rows[0].ingested_at == "2026-11-23T08:00:00.000000Z"


# ---------------------------------------------------------------------------
# BUG-5 → BUG-8: nhất quán contract & warning nhiễu
# ---------------------------------------------------------------------------


def test_bug05_nested_sai_kieu_phai_cung_error_code_giua_cac_source(snapshot):
    ta = adapt_tripadvisor(
        snapshot("ta.json", [
            {"record_id": "r1", "source_url": "https://x", "reviews": "oops"},
        ])
    )
    tt = adapt_tiktok(snapshot("tt.json", [{"video_id": "v1", "comments": "oops"}]))
    # hiện tại: "invalid_reviews" vs "invalid_nested_records"
    assert ta.errors[0].code == tt.errors[0].code


def test_bug06_bo_qua_collected_field_null(snapshot):
    records = [
        {"video_id": "v1", "comments": [], "crawl_time": None,
         "crawl_date": "2026-11-23"},
    ]
    row = adapt_tiktok(snapshot("tt.json", records)).rows[0]
    # crawl_time tồn tại nhưng null → hiện tại chọn nó, bỏ qua crawl_date hợp lệ
    assert row.source_collected_at_raw == "2026-11-23"


def test_bug07_khong_co_comment_count_thi_khong_warn_mismatch(snapshot):
    records = [{"video_id": "v1", "comments": []}]  # source không cung cấp count
    result = adapt_tiktok(snapshot("tt.json", records))
    # hiện tại: None != 0 → warning nhiễu
    assert not any(w.code == "comment_count_mismatch" for w in result.warnings)


def test_bug08_foody_name_rong_phai_bi_reject(snapshot):
    # hai quán khác nhau, name rỗng → đụng cùng fallback hash, coi là duplicate
    records = [{"name": "", "rating_avg": 4.5}, {"name": "", "rating_avg": 3.2}]
    result = adapt_foody(snapshot("foody.json", records))
    assert result.rejected_records == 2


# ---------------------------------------------------------------------------
# BUG-9, BUG-10: hiệu năng & lineage (mức 🟢)
# ---------------------------------------------------------------------------


def test_bug09_canonical_json_chi_serialize_mot_lan(snapshot, monkeypatch):
    calls = []
    original = adapters.rfc8785.dumps

    def counting(value):
        calls.append(1)
        return original(value)

    monkeypatch.setattr(adapters.rfc8785, "dumps", counting)
    adapt_foody(snapshot("foody.json", [{"name": "A", "source_url": "https://x"}]))
    # hiện tại: 2 lần (payload_hash + payload_json) cho cùng 1 record
    assert len(calls) == 1


def test_bug10_source_file_on_dinh_khong_phu_thuoc_cwd(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    (data / "foody.json").write_text(json.dumps([{"name": "A"}]), encoding="utf-8")
    scripts = tmp_path / "scripts"
    scripts.mkdir()

    monkeypatch.chdir(tmp_path)
    r1 = adapt_foody(Path("data/foody.json"))
    monkeypatch.chdir(scripts)
    r2 = adapt_foody(Path("../data/foody.json"))

    assert r1.source_file == r2.source_file