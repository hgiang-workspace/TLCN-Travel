import json
from dataclasses import asdict

from travel_intelligence.ingestion.mia import adapt_mia
from travel_intelligence.silver.mia import normalize


def test_mia_section_links_and_content(tmp_path):
    path = tmp_path / "mia.jsonl"
    image = dict(url="https://mia.vn/2.jpg", file="images/2.jpg", section=2, alt="Hồ")
    record = dict(
        source_url="https://mia.vn/test",
        title="Đà Lạt",
        province_id="lam-dong",
        destination_id=78,
        sections=[
            dict(section_title=None, content="(Ảnh: @abc)\n!!!"),
            dict(
                section_title="Chơi gì",
                content=(
                    "Chơi gì\nChèo SUP. Ảnh minh họa: A\nXem thêm: link\nĐặt ngay phòng"
                ),
            ),
            dict(section_title="Ăn gì", content="Bánh căn. " * 40),
        ],
        images=[image, dict(image, file="images/1.jpg", section=None)],
    )
    path.write_text(json.dumps(record), encoding="utf-8")
    batch = adapt_mia(path)
    assert batch.accepted_records == 1
    assert adapt_mia(path).batch_id == batch.batch_id
    tables, _ = normalize(
        map(asdict, batch.rows),
        {"lam-dong"},
        {78: "lam-dong"},
        chunk_size=100,
        chunk_overlap=10,
    )
    first, *rest = tables["mia_articles_chunk"]
    assert first["content"] == "Chèo SUP."
    assert first["section_index"] == 2
    assert rest and all(
        r["section_index"] == 3 and len(r["content"]) <= 100 for r in rest
    )
    assert [r["section_index"] for r in tables["mia_images"]] == [2, None]
    assert tables["mia_images"][0]["article_id"] == first["article_id"]
    image["section"] = 4
    path.write_text(json.dumps(record), encoding="utf-8")
    assert adapt_mia(path).rejected_records == 1


def test_mia_photo_credit_variants_and_useful_photo_details():
    from collections import Counter

    from travel_intelligence.silver.mia import clean_content

    _, text = clean_content(
        {
            "section_title": "Tham quan",
            "content": "Bình minh. \ufeffẢnh: 360GO!\nBãi biển. @Ảnh: Mr. Mlem\n"
            "Hoa nởẢnh: Foody\nThác nước ảnh minh họa: MIA\n"
            "Cổng vào, nguồn ảnh: Báo A\nChú thích ảnh: Tác giả\n"
            "Đặt khách sạn giá rẻ\nPhí chụp ảnh: 20.000đ\nMáy ảnh: Mang thêm pin.",
        },
        Counter(),
    )
    assert text.split("\n\n") == [
        "Bình minh.",
        "Bãi biển.",
        "Hoa nở",
        "Thác nước",
        "Cổng vào",
        "Phí chụp ảnh: 20.000đ",
        "Máy ảnh: Mang thêm pin.",
    ]
