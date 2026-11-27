"""Conservative, reproducible text-only relevance screening; not video verification."""
# ruff: noqa: E501 -- keep domain expressions readable as complete patterns

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import re
import unicodedata
from collections import Counter
from pathlib import Path

VERSION = "description-screen-v1"


def normalize(text: str) -> str:
    text = unicodedata.normalize("NFKD", text.casefold().replace("đ", "d"))
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


# Match substantive caption text, never target province, keyword or author.
POSITIVE = (
    (
        "hoạt động tham quan/du lịch",
        r"\b(?:tham quan|du khach|khach du lich|chuyen du lich|di du lich|kinh nghiem du lich|cam nang du lich|lich trinh du lich|dia diem du lich|diem den du lich|travel guide|walking tour|boat tour|food tour|day trip|sightseeing|tourist attraction)\b",
    ),
    (
        "trải nghiệm lưu trú",
        r"\b(?:khach san|resort|homestay|hostel|hotel review|hotel stay|nghi dem tren du thuyen|ngu dem tren du thuyen)\b",
    ),
    (
        "địa điểm thiên nhiên/tham quan",
        r"\b(?:vuon quoc gia|hang dong|di tich|bao tang|cong vien nuoc|khu du lich|khu vui choi|thien vien|chua thien mu|chua dau|den do|den ly bat de|thanh ban phu|nha tu hoa lo|dong trung trang|dong huy[e]?n khong|trang an grottoes|cuc phuong|phong nha cave|cat ba island|lan ha bay|ha long bay|halong bay|bai tu long|perfume river|imperial city|royal tomb)\b",
    ),
    (
        "trải nghiệm ăn uống/địa điểm ẩm thực",
        r"\b(?:review quan an|review nha hang|review quan cafe|review quan ca phe|cho dem|night market|street food|food review|food market|quan an ngon|quan ca phe|quan cafe|cafe cho meo|ca phe cho meo)\b",
    ),
    (
        "di chuyển phục vụ chuyến đi",
        r"\b(?:kinh nghiem di xe|kinh nghiem di tau|ve may bay|airport transfer|airport shuttle|bus journey|train journey|huong dan di chuyen|thue xe du lich)\b",
    ),
)
NEGATIVE = (
    (
        "nội dung bất động sản",
        r"\b(?:bat dong san|dat nen|rao ban nha|ban nha|nha ban (?:dien tich|gia|rong)|ban dat|ban can ho|ban biet thu|ban lo dat|mua ban nha|sang nhuong nha|real estate|property for sale)\b",
    ),
    (
        "chăn nuôi/sản xuất nông nghiệp",
        r"\b(?:con giong|chan nuoi|nong nghiep tuan hoan|quy trinh.{0,40}nong nghiep|giong de|de giong)\b",
    ),
    (
        "đào tạo hoặc dịch vụ thẩm mỹ chuyên biệt",
        r"\b(?:botox|phun xam|dao tao hoc vien|xoa xam|che.{0,15}hinh xam|mesotherapy|triet long|tri mun|cang da)\b",
    ),
    (
        "tuyển dụng",
        r"\b(?:tuyen dung|tuyen nhan vien|tuyen cong nhan|ung tuyen|job vacancy|we are hiring)\b",
    ),
)


def classify(description: str) -> tuple[str, str]:
    # Remove hashtags/mentions before scoring so location/travel tags alone do not pass.
    caption = re.sub(r"(?<!\w)[#@][\w.]+", " ", description, flags=re.UNICODE)
    text = normalize(caption)
    prefix = f"Sàng lọc tự động {VERSION}; chỉ mô tả, chưa xem video nguồn. "
    if not text:
        return "uncertain", prefix + "Không có mô tả có nội dung ngoài hashtag/mention."
    positive = next(
        (reason for reason, pattern in POSITIVE if re.search(pattern, text)), None
    )
    negative = next(
        (reason for reason, pattern in NEGATIVE if re.search(pattern, text)), None
    )
    if positive and negative:
        return "uncertain", prefix + f"Tín hiệu mâu thuẫn: {positive}; {negative}."
    if negative:
        return "irrelevant", prefix + f"Mô tả cho thấy {negative}."
    if positive:
        return (
            "relevant",
            prefix + f"Mô tả có {positive}; không xác minh địa lý thực tế.",
        )
    return "uncertain", prefix + "Chưa đủ nội dung rõ để xác định mức liên quan."


def apply_reviews(rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], int]:
    result = []
    seen = set()
    changed = 0
    for row in rows:
        key = (row["platform"], row["video_id"])
        if not all(key) or key in seen:
            raise ValueError(f"Missing/duplicate video identity: {key}")
        seen.add(key)
        if row["relevance_status"] not in {
            "unreviewed",
            "relevant",
            "irrelevant",
            "uncertain",
        }:
            raise ValueError(f"Invalid review status for {key}")
        updated = dict(row)
        if row["relevance_status"] == "unreviewed":
            updated["relevance_status"], updated["review_note"] = classify(
                row["description"]
            )
            changed += 1
        result.append(updated)
    return result, changed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument(
        "--apply", action="store_true", help="Update only unreviewed rows in place"
    )
    args = parser.parse_args()
    original = args.input.read_bytes()
    reader = csv.DictReader(io.StringIO(original.decode("utf-8-sig"), newline=""))
    fields = reader.fieldnames
    required = {
        "platform",
        "video_id",
        "description",
        "relevance_status",
        "review_note",
    }
    if not required.issubset(fields or []):
        raise ValueError("CSV is missing required review columns")
    rows = list(reader)
    reviewed, changed = apply_reviews(rows)
    print("Source SHA256:", hashlib.sha256(original).hexdigest())
    print("Rows:", len(reviewed), "New text-screened rows:", changed)
    print("Labels:", dict(Counter(row["relevance_status"] for row in reviewed)))
    if args.apply:
        payload = io.StringIO(newline="")
        writer = csv.DictWriter(payload, fieldnames=fields)
        writer.writeheader()
        writer.writerows(reviewed)
        if args.input.read_bytes() != original:
            raise RuntimeError("CSV changed during review; refusing to overwrite")
        temporary = args.input.with_suffix(args.input.suffix + ".review.tmp")
        with temporary.open("x", encoding="utf-8-sig", newline="") as handle:
            handle.write(payload.getvalue())
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, args.input)
        print("Updated:", args.input)


if __name__ == "__main__":
    main()
