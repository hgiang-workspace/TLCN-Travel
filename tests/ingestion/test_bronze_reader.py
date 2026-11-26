"""Full test suite cho BronzeSnapshotReader — viết theo code hiện tại (không cache).

GREEN: khóa hành vi đúng hiện có (gồm guard chống-cache).
RED:   tái hiện R1 (validate sau yield), R2 (verify không mở Parquet),
       R3 (manifest malformed bị coerce / lọt exception thô).
"""

from __future__ import annotations

import hashlib
import io
import json
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

# ⚠️ Đổi theo tên module thật:
# grep -rl "class BronzeSnapshotReader" src/ | sed 's|^src/||; s|\.py$||; s|/|.|g'
from travel_intelligence.ingestion.bronze_read import (
    BronzeConsistencyError,
    BronzeObjectPin,
    BronzeSnapshotReader,
    BronzeVerification,
    pin_bronze_objects,
)

SCHEMA = pa.schema(
    [
        ("source_row_index", pa.int64()),
        ("source_id", pa.string()),
        ("batch_id", pa.string()),
        ("payload_hash", pa.string()),
        ("payload_json", pa.string()),
    ]
)
BATCH = "b_tripadvisor_test"
MKEY = "bronze/manifests/x.json"
PKEY = "bronze/data/x.parquet"
A_MKEY, A_PKEY = "bronze/manifests/a.json", "bronze/data/a.parquet"
B_MKEY, B_PKEY = "bronze/manifests/b.json", "bronze/data/b.parquet"
PKEY2 = "bronze/data/y.parquet"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class CountingStore:
    """ObjectStore in-memory, đếm số lần get mỗi key."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = dict(objects)
        self.calls: Counter[str] = Counter()

    def get(self, key: str) -> bytes | None:
        self.calls[key] += 1
        return self.objects.get(key)


def pin_hash(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def make_row(i: int = 0, **over) -> dict:
    pj = json.dumps({"record_id": f"r{i}"})
    row = {
        "source_row_index": i,
        "source_id": "tripadvisor",
        "batch_id": BATCH,
        "payload_hash": hashlib.sha256(pj.encode()).hexdigest(),
        "payload_json": pj,
    }
    row.update(over)
    return row


def make_parquet(rows: list[dict]) -> bytes:
    sink = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), sink)
    return sink.getvalue()


def make_manifest(rows, *, parquet_key=PKEY, batch_id=BATCH, drop=(), **over) -> bytes:
    m = {
        "status": "success",
        "contract_version": "bronze-contract-v2",
        "schema_version": "bronze-v2",
        "source_id": "tripadvisor",
        "batch_id": batch_id,
        "parquet_key": parquet_key,
        "row_count": len(rows),
        "payload_hashes": [r["payload_hash"] for r in rows],
    }
    m.update(over)
    for key in drop:
        m.pop(key)
    return json.dumps(m).encode()


@pytest.fixture
def env():
    def _build(rows=None, *, parquet_raw=None, drop=(), reader_kwargs=None, **manifest_over):
        rows = [make_row(0)] if rows is None else rows
        store = CountingStore(
            {
                PKEY: parquet_raw if parquet_raw is not None else make_parquet(rows),
                MKEY: make_manifest(rows, drop=drop, **manifest_over),
            }
        )
        reader = BronzeSnapshotReader(store, **(reader_kwargs or {}))
        return store, reader

    return _build


@pytest.fixture
def bronze(env):
    """Môi trường chuẩn + pins hợp lệ."""

    def _build(**kwargs):
        store, reader = env(**kwargs)
        return store, reader, pin_bronze_objects(store, [MKEY])

    return _build


# ---------------------------------------------------------------------------
# GREEN: hành vi đúng hiện có — happy path
# ---------------------------------------------------------------------------


def test_happy_path_records_kem_lineage(bronze):
    store, reader, pins = bronze()
    rows = list(reader.records(pins))
    assert len(rows) == 1
    row = rows[0]
    assert row["source_row_index"] == 0
    assert row["payload_json"] == json.dumps({"record_id": "r0"})
    assert row["manifest_key"] == MKEY
    assert row["bronze_object_sha256"] == pins[0].parquet_sha256
    assert row["bronze_object_uri"] == f"s3://{PKEY}"


def test_verify_tra_ve_hai_verification_moi_pin(bronze):
    store, reader, pins = bronze()
    results = reader.verify(pins)
    assert isinstance(results, tuple)
    assert [v.reference for v in results] == [MKEY, PKEY]
    assert all(isinstance(v, BronzeVerification) and v.queryable for v in results)


def test_verify_pins_rong_raise(bronze):
    store, reader, _ = bronze()
    with pytest.raises(BronzeConsistencyError, match="at least one Bronze object pin"):
        reader.verify(())


# ---------------------------------------------------------------------------
# GREEN: pin & _load bắt đúng các trường hợp hỏng
# ---------------------------------------------------------------------------


def test_pin_manifest_missing():
    store = CountingStore({PKEY: make_parquet([make_row(0)])})
    with pytest.raises(BronzeConsistencyError, match="manifest is missing"):
        pin_bronze_objects(store, [MKEY])


def test_pin_parquet_missing():
    store = CountingStore({MKEY: make_manifest([make_row(0)])})
    with pytest.raises(BronzeConsistencyError, match="Parquet is missing"):
        pin_bronze_objects(store, [MKEY])


def test_object_bi_xoa_sau_khi_pin(bronze):
    store, reader, pins = bronze()
    store.objects.pop(PKEY)
    with pytest.raises(BronzeConsistencyError, match="unavailable"):
        list(reader.records(pins))


@pytest.mark.parametrize(
    "over",
    [
        {"status": "failed"},
        {"contract_version": "bronze-contract-v1"},
        {"schema_version": "bronze-v1"},
        {"source_id": "foody"},
    ],
    ids=["status", "contract", "schema", "source"],
)
def test_manifest_ineligible(bronze, over):
    store, reader, pins = bronze(**over)
    with pytest.raises(BronzeConsistencyError, match="ineligible"):
        reader.verify(pins)


def test_parquet_key_trong_manifest_phai_khop_pin():
    rows = [make_row(0)]
    other = make_parquet(rows)
    store = CountingStore(
        {
            MKEY: make_manifest(rows),  # manifest khai PKEY
            PKEY: make_parquet(rows),
            PKEY2: other,
        }
    )
    pin = BronzeObjectPin(
        MKEY, pin_hash(store.objects[MKEY]), PKEY2, pin_hash(other)
    )
    reader = BronzeSnapshotReader(store)
    with pytest.raises(BronzeConsistencyError, match="ineligible"):
        reader.verify((pin,))


# ---------------------------------------------------------------------------
# GREEN: allowed_sources
# ---------------------------------------------------------------------------


def test_allowed_sources_tuong_minh_cho_phep_foody(bronze):
    rows = [make_row(0, source_id="foody")]
    store, reader, pins = bronze(
        rows=rows,
        source_id="foody",
        reader_kwargs={"allowed_sources": ("foody",)},
    )
    assert [r["source_id"] for r in reader.records(pins)] == ["foody"]


def test_mac_dinh_chi_cho_phep_tripadvisor(bronze):
    store, reader, pins = bronze(rows=[make_row(0, source_id="foody")], source_id="foody")
    with pytest.raises(BronzeConsistencyError, match="ineligible"):
        reader.verify(pins)


def test_allowed_sources_rong_raise_valueerror(env):
    store, _ = env()
    with pytest.raises(ValueError):
        BronzeSnapshotReader(store, allowed_sources=())


# ---------------------------------------------------------------------------
# GREEN: kiểm tra từng row chạy TRƯỚC yield (điểm đúng duy nhất của R1)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "field,value", [("source_id", "tiktok"), ("batch_id", "khac")]
)
def test_row_identity_mismatch_raise_truoc_yield(bronze, field, value):
    pq_rows = [make_row(0, **{field: value})]
    store, reader, pins = bronze(parquet_raw=make_parquet(pq_rows))
    with pytest.raises(BronzeConsistencyError, match="identity mismatch"):
        next(reader.records(pins))


def test_records_sap_xep_theo_manifest_key():
    rows_a = [make_row(0, batch_id="batch_a")]
    rows_b = [make_row(0, batch_id="batch_b")]
    store = CountingStore(
        {
            A_MKEY: make_manifest(rows_a, parquet_key=A_PKEY, batch_id="batch_a"),
            A_PKEY: make_parquet(rows_a),
            B_MKEY: make_manifest(rows_b, parquet_key=B_PKEY, batch_id="batch_b"),
            B_PKEY: make_parquet(rows_b),
        }
    )
    reader = BronzeSnapshotReader(store)
    pins = pin_bronze_objects(store, [B_MKEY, A_MKEY])  # đưa B vào trước
    assert [r["batch_id"] for r in reader.records(pins)] == ["batch_a", "batch_b"]


# ---------------------------------------------------------------------------
# GREEN: khóa quyết định KHÔNG CACHE
# ---------------------------------------------------------------------------


def test_khong_cache_moi_lan_truy_cap_tai_lai_tu_store(bronze):
    store, reader, pins = bronze()
    reader.verify(pins)
    list(reader.records(pins))
    # pin(1) + verify(1) + records(1) = 3: chủ đích re-verify store mỗi lần.
    # Nếu sau này thêm cache, test này sẽ đỏ.
    assert store.calls[MKEY] == 3
    assert store.calls[PKEY] == 3


def test_ghi_de_parquet_giua_verify_va_records_bi_phat_hien(bronze):
    store, reader, pins = bronze()
    reader.verify(pins)
    store.objects[PKEY] = make_parquet([make_row(0), make_row(1)])  # V2, hash khác
    with pytest.raises(BronzeConsistencyError, match="Parquet hash mismatch"):
        list(reader.records(pins))


def test_ghi_de_manifest_giua_verify_va_records_bi_phat_hien(bronze):
    store, reader, pins = bronze()
    reader.verify(pins)
    store.objects[MKEY] = make_manifest([make_row(0)], row_count=99)
    with pytest.raises(BronzeConsistencyError, match="manifest hash mismatch"):
        list(reader.records(pins))


# ---------------------------------------------------------------------------
# RED — R1: object lỗi phải bị chặn TRƯỚC khi row đầu tiên thoát ra
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "rows,over",
    [
        ([make_row(0)], {"row_count": 5}),
        ([make_row(0)], {"payload_hashes": ["sai"]}),
        ([make_row(0), make_row(0)], {}),  # source_row_index trùng
    ],
    ids=["row_count", "payload_hashes", "duplicate_index"],
)
def test_bug01_loi_object_phai_raise_truoc_khi_yield(bronze, rows, over):
    store, reader, pins = bronze(rows=rows, **over)
    # hiện tại: next() vẫn trả row, lỗi chỉ nằm ở cuối generator
    with pytest.raises(BronzeConsistencyError):
        next(reader.records(pins))


def test_bug01b_break_som_khong_duoc_bo_qua_validation(bronze):
    store, reader, pins = bronze(row_count=5)  # parquet 1 row, manifest khai 5
    received = []
    with pytest.raises(BronzeConsistencyError):
        for row in reader.records(pins):
            received.append(row)
            break  # generator đóng → check cuối không bao giờ chạy
    assert received == []


# ---------------------------------------------------------------------------
# RED — R2: verify phải mở Parquet thật; lỗi PyArrow phải đúng loại
# ---------------------------------------------------------------------------


def test_bug02_verify_phai_phat_hien_parquet_hong(bronze):
    store, reader, pins = bronze(parquet_raw=b"day khong phai parquet")
    # hiện tại: verify pass, queryable=True dù bytes là rác
    with pytest.raises(BronzeConsistencyError):
        reader.verify(pins)


def test_bug02b_records_parquet_hong_raise_dung_loai(bronze):
    store, reader, pins = bronze(parquet_raw=b"day khong phai parquet")
    # hiện tại: pyarrow.lib.ArrowInvalid lọt ra ngoài contract
    with pytest.raises(BronzeConsistencyError):
        list(reader.records(pins))


# ---------------------------------------------------------------------------
# RED — R3: manifest malformed phải raise BronzeConsistencyError, không coerce
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("raw", [b"{not json", b"[]", b'"hello"'])
def test_bug03_manifest_hong_o_pin_raise_dung_loai(raw):
    store = CountingStore({MKEY: raw})
    with pytest.raises(BronzeConsistencyError):
        pin_bronze_objects(store, [MKEY])


def test_bug03b_thieu_batch_id_phai_reject_o_verify(bronze):
    store, reader, pins = bronze(drop=("batch_id",))
    # hiện tại: verify pass, records mới KeyError giữa stream
    with pytest.raises(BronzeConsistencyError):
        reader.verify(pins)


@pytest.mark.parametrize("bad_count", [True, "1", 1.0])
def test_bug03c_row_count_sai_kieu_phai_reject(bronze, bad_count):
    store, reader, pins = bronze(row_count=bad_count)  # int(bad_count) đều = 1
    with pytest.raises(BronzeConsistencyError):
        reader.verify(pins)


def test_bug03d_thieu_payload_hashes_phai_reject(bronze):
    store, reader, pins = bronze(rows=[], drop=("payload_hashes",))
    # 0 row + `or ()` → hiện tại pass oan
    with pytest.raises(BronzeConsistencyError):
        reader.verify(pins)


def test_bug03e_parquet_key_khong_phai_str_phai_reject_o_pin():
    rows = [make_row(0)]
    store = CountingStore(
        {
            MKEY: make_manifest(rows, parquet_key=123),
            "123": make_parquet(rows),
        }
    )
    # hiện tại: str(123) = "123" → pin rác được tạo, không bao giờ verify nổi
    with pytest.raises(BronzeConsistencyError, match="parquet_key"):
        pin_bronze_objects(store, [MKEY])


def test_bug03f_thieu_parquet_key_message_phai_ro_rang():
    store = CountingStore({MKEY: make_manifest([make_row(0)], drop=("parquet_key",))})
    # hiện tại: `or ""` → message "Bronze Parquet is missing: " (key rỗng)
    with pytest.raises(BronzeConsistencyError, match="parquet_key"):
        pin_bronze_objects(store, [MKEY])