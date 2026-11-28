import importlib.util
from pathlib import Path

import pytest

PATH = Path(__file__).resolve().parents[2] / "ingestion/tiktok/review_descriptions.py"
spec = importlib.util.spec_from_file_location("description_review", PATH)
review = importlib.util.module_from_spec(spec)
spec.loader.exec_module(review)


@pytest.mark.parametrize(
    "text,expected",
    [
        ("", "uncertain"),
        ("#dulich #tiktoktravel #danang", "uncertain"),
        ("14 Quảng Ninh điểm danh", "uncertain"),
        ("Một cảnh tượng hiếm thấy #dulich", "uncertain"),
        ("Nhà bạn có gần Trường Lũy không?", "uncertain"),
        ("Nhà phố cổ cực hiếm nhà bán diện tích rộng", "irrelevant"),
        ("Trại Dê. Con giống chọn lọc, nông nghiệp tuần hoàn", "irrelevant"),
        ("Tuyển công nhân có tay nghề", "irrelevant"),
        ("Tham quan resort đang bán bất động sản", "uncertain"),
        ("Walking tour in Hue", "relevant"),
        ("Review quán ăn ngon ở Hà Nội", "relevant"),
        ("Khám phá vườn quốc gia Cát Bà", "relevant"),
    ],
)
def test_conservative_text_classification(text, expected):
    label, note = review.classify(text)
    assert label == expected
    assert "chưa xem video nguồn" in note


def test_existing_labels_and_all_evidence_fields_preserved():
    rows = [
        {
            "platform": "tiktok",
            "video_id": "1234567890123456789",
            "relevance_status": "relevant",
            "review_note": "Owner reviewed",
            "description": "",
            "target_provinces": "A",
            "video_url": "https://example.test",
        },
        {
            "platform": "tiktok",
            "video_id": "2",
            "relevance_status": "unreviewed",
            "review_note": "",
            "description": "",
            "target_provinces": "B",
        },
    ]
    result, changed = review.apply_reviews(rows)
    assert changed == 1
    assert result[0] == rows[0]
    assert rows[1]["relevance_status"] == "unreviewed"
    assert result[1]["relevance_status"] == "uncertain"
    for key in ("platform", "video_id", "description", "target_provinces"):
        assert result[1][key] == rows[1][key]


def test_duplicate_ids_rejected():
    row = {
        "platform": "tiktok",
        "video_id": "1",
        "relevance_status": "unreviewed",
        "description": "",
        "review_note": "",
    }
    with pytest.raises(ValueError, match="duplicate"):
        review.apply_reviews([row, row])
