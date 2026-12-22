import json
from dataclasses import asdict
from datetime import datetime, timezone

import pytest

from travel_intelligence.ingestion.blog import adapt_blog, canonical_article_url
from travel_intelligence.ingestion.bronze_writer import LocalObjectStore, publish_bronze
from travel_intelligence.silver.blog import (
    clean_sections,
    normalize_blog,
    split_section,
)


@pytest.fixture
def raw(tmp_path):
    record = {
        "destination": "Đà Lạt",
        "province_id": "lam-dong",
        "destination_id": 78,
        "query": "cẩm nang du lịch Đà Lạt",
        "search_url": "https://www.ivivu.com/blog/",
        "rank": 1,
        "url": "https://www.ivivu.com/blog/da-lat/",
        "title": "Du lịch Đà Lạt",
        "html": "<h1>Du lịch Đà Lạt</h1><h2>Di chuyển</h2><p>Nhà xe: 1900 6067.</p>"
        "<p>Vé vào cửa 100.000 đồng. Mở cửa 08:00.</p>"
        "<p>👉 Click đặt ngay khách sạn giá tốt!</p>"
        '<script>bad_script()</script><img src="ad.jpg">'
        '<p>Xem thêm bài viết:</p><p><a href="/other">Bài không liên quan</a></p>'
        "<h3>Gọi ngay 1900 1870 để được tư vấn tại iVIVU.com!</h3>"
        "<h4>Đánh giá bài viết này</h4>",
        "html_format": "article-elements-v1",
        "text": "Original source text",
        "published_at": None,
        "crawled_at": "2026-12-16T20:00:00+00:00",
    }
    folder = tmp_path / "raw" / "lam-dong"
    folder.mkdir(parents=True)
    file = folder / "da-lat.jsonl"
    file.write_text(json.dumps(record, ensure_ascii=False) + "\n")
    (folder / "empty.jsonl").touch()
    (folder / "da-lat.checkpoint.json").write_text("invalid checkpoint, ignored")
    (folder.parent / "errors.jsonl").write_text("invalid crawler error, not a data row")
    return folder.parent, record, file


def test_adapter_preserves_raw_ids_html_and_stable_batch(raw, tmp_path):
    root, record, file = raw
    first = adapt_blog(root)
    second = adapt_blog(root, ingested_at=datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert first.accepted_records == 1 and not first.rejected_records
    assert first.batch_id == second.batch_id
    assert json.loads(first.rows[0].payload_json) == record
    assert [w.code for w in first.warnings] == ["empty_blog_file"]
    store = LocalObjectStore(tmp_path / "objects")
    written = publish_bronze(store, first)
    repeated = publish_bronze(store, second)
    assert written.status == "published" and repeated.status == "already_published"
    record["text"] = "Updated raw"
    file.write_text(json.dumps(record) + "\n")
    assert adapt_blog(root).batch_id != first.batch_id


def test_cleaning_keeps_travel_details_but_removes_promotions(raw):
    _, record, _ = raw
    sections, counts = clean_sections(record["html"], record["title"])
    text = "\n".join(s for _, s in sections)
    assert "1900 6067" in text and "100.000 đồng" in text and "08:00" in text
    for unwanted in (
        "Click",
        "1870",
        "bad_script",
        "Bài không liên quan",
        "Đánh giá",
        "<h2>",
    ):
        assert unwanted not in text
    assert counts["removed_ad_blocks"] == 2
    assert sections[0][0] == "Di chuyển"


def test_chunk_boundaries_overlap_and_no_character_loss():
    content = " ".join(f"word{i}" for i in range(300))
    chunks = list(split_section(content, 150, 20))
    assert all(0 < len(c) <= 150 for c in chunks)
    assert all(word in set(" ".join(chunks).split()) for word in content.split())
    # A sentence longer than the limit is split without overlapping fragments.
    assert len(" ".join(chunks).split()) == 300
    assert list(split_section("short tail", 150, 20)) == ["short tail"]
    assert "".join(split_section("x" * 350, 100, 20)) == "x" * 350


def test_headings_define_scope_without_becoming_body():
    html = (
        "<h1>Bài gốc</h1><p>Mở đầu.</p>"
        "<h2>Ăn uống</h2><h3>Món địa phương</h3><h4>Quán ăn</h4>"
        "<h5>Giá vé</h5><h6>Trẻ em</h6><p>Miễn phí.</p>"
        "<h2>Di chuyển</h2><p>Xe máy.</p><h2>Mục trống</h2>"
    )
    sections, _ = clean_sections(html, "Bài gốc")
    assert sections == [
        (None, "Mở đầu."),
        ("Ăn uống > Món địa phương > Quán ăn > Giá vé > Trẻ em", "Miễn phí."),
        ("Di chuyển", "Xe máy."),
    ]
    assert clean_sections("<h1>Phần riêng</h1><p>Nội dung.</p>", "Bài gốc")[0] == [
        ("Phần riêng", "Nội dung.")
    ]
    assert clean_sections(
        "<blockquote><h2>Ăn uống</h2><p>Phở.</p>"
        "<h2>Di chuyển</h2><p>Xe máy.</p></blockquote>",
        "Bài gốc",
    )[0] == [("Ăn uống", "Phở."), ("Di chuyển", "Xe máy.")]


def test_bold_headings_inline_emphasis_and_short_facts():
    html = (
        "<h2>Di chuyển</h2>"
        "<p><strong>Xe máy</strong></p><p>Đi 5 km.</p>"
        "<p>Đường <b>đèo</b> quanh co.</p>"
        "<p><b>Xe buýt</b><br/>Vé 20.000 đồng.</p>"
        "<h2>Lưu ý</h2><p><strong>Địa chỉ: 12B</strong></p>"
        "<p><strong>Miễn phí.</strong></p><p><b>Ngắn</b></p>"
    )
    sections, _ = clean_sections(html, "Bài gốc")
    assert sections == [
        ("Di chuyển > Xe máy", "Đi 5 km.\n\nĐường đèo quanh co."),
        ("Di chuyển > Xe buýt", "Vé 20.000 đồng."),
        ("Lưu ý", "Địa chỉ: 12B\n\nMiễn phí.\n\nNgắn"),
    ]
    assert clean_sections(
        '<strong>Ăn uống</strong><b><a href="/pho">Phở</a></b><p>Giá 30.000 đồng.</p>',
        "Bài gốc",
    )[0] == [("Ăn uống > Phở", "Giá 30.000 đồng.")]


def test_real_body_is_not_deleted_by_title_equality_or_section_dedup():
    sections, _ = clean_sections(
        "<h2>Miễn phí</h2><p>Miễn phí</p>"
        "<h2>Giá vé</h2><p>Miễn phí</p><h2>Chỉ có heading</h2>",
        "Bài gốc",
    )
    assert sections == [("Miễn phí", "Miễn phí"), ("Giá vé", "Miễn phí")]


def test_sentence_boundaries_complete_overlap_and_short_paragraphs():
    sentences = [f"Câu số {i:02d} đầy đủ." for i in range(30)]
    chunks = list(split_section(" ".join(sentences), 100, 30))
    assert all(len(chunk) <= 100 and chunk.endswith(".") for chunk in chunks)
    assert all(chunk.startswith("Câu số ") for chunk in chunks)
    assert all(sentence in " ".join(chunks) for sentence in sentences)
    assert any(
        any(
            left.endswith(sentence) and right.startswith(sentence)
            for sentence in sentences
        )
        for left, right in zip(chunks, chunks[1:])
    )
    # An earlier boundary is valid even when it creates a very short chunk.
    text = "Ghi chú.\n\n" + " ".join(sentences) + "\n\nĐoạn cuối"
    chunks = list(split_section(text, 100, 0))
    assert chunks[0] == "Ghi chú." and chunks[-1].endswith("Đoạn cuối")
    assert all(sentence in " ".join(chunks) for sentence in sentences)
    # Drop overlap if it would force cutting the next otherwise fitting sentence.
    first, second = "A" * 30 + ".", "B" * 89 + "."
    assert list(split_section(first + " " + second, 100, 40)) == [first, second]


def test_silver_uses_source_geography_and_deduplicates_article(raw):
    root, record, file = raw
    other = {**record, "destination_id": 79, "destination": "Bảo Lộc"}
    file.write_text(json.dumps(record) + "\n" + json.dumps(other) + "\n")
    batch = adapt_blog(root)
    rows = [asdict(r) for r in batch.rows]
    tables, quality = normalize_blog(
        rows, {"lam-dong"}, {78: "lam-dong", 79: "lam-dong"}
    )
    chunks = tables["blog_articles_chunk"]
    assert quality["articles"] == 1 and len(chunks) == 1
    assert len(tables["blog_article_destinations"]) == 2
    assert chunks[0]["published_at"] is None and chunks[0]["chunk_index"] == 1
    assert len(chunks[0]) == 9
    repeated, _ = normalize_blog(rows, {"lam-dong"}, {78: "lam-dong", 79: "lam-dong"})
    assert repeated == tables
    with pytest.raises(ValueError, match="conflict"):
        normalize_blog(rows, {"lam-dong", "ha-noi"}, {78: "ha-noi", 79: "lam-dong"})
    with pytest.raises(ValueError, match="chunk_overlap"):
        normalize_blog(rows, {"lam-dong"}, {78: "lam-dong"}, chunk_overlap=1000)


def test_bad_raw_and_empty_cleaned_content_fail(raw):
    root, record, file = raw
    record["destination_id"] = "78"
    file.write_text(json.dumps(record) + "\n")
    assert adapt_blog(root).rejected_records == 1
    record["destination_id"] = 78
    record["html"] = "<p>Click đặt ngay khách sạn!</p>"
    file.write_text(json.dumps(record) + "\n")
    with pytest.raises(ValueError, match="No blog content"):
        normalize_blog(
            [asdict(r) for r in adapt_blog(root).rows], {"lam-dong"}, {78: "lam-dong"}
        )


def test_canonical_url_only_removes_tracking_and_fragment():
    assert (
        canonical_article_url("https://www.ivivu.com/blog/a/?utm_source=x&id=4#section")
        == "https://www.ivivu.com/blog/a?id=4"
    )


def test_latest_observation_wins_and_equal_time_conflicts_fail(raw):
    root, record, file = raw
    later = {
        **record,
        "title": "New article title",
        "crawled_at": "2026-12-17T00:00:00+00:00",
    }
    file.write_text(json.dumps(record) + "\n" + json.dumps(later) + "\n")
    rows = [asdict(r) for r in adapt_blog(root).rows]
    tables, _ = normalize_blog(rows, {"lam-dong"}, {78: "lam-dong"})
    assert {r["title"] for r in tables["blog_articles_chunk"]} == {later["title"]}
    record["crawled_at"] = later["crawled_at"]
    file.write_text(json.dumps(record) + "\n" + json.dumps(later) + "\n")
    with pytest.raises(ValueError, match="Conflicting article"):
        normalize_blog(
            [asdict(r) for r in adapt_blog(root).rows],
            {"lam-dong"},
            {78: "lam-dong"},
        )


def test_null_destination_keeps_article_without_inventing_link(raw):
    root, record, file = raw
    record["destination_id"] = None
    file.write_text(json.dumps(record) + "\n")
    tables, quality = normalize_blog(
        [asdict(r) for r in adapt_blog(root).rows], {"lam-dong"}, {}
    )
    assert tables["blog_articles_chunk"]
    assert not tables["blog_article_destinations"]
    assert quality["unmapped_destination_rows"] == 1


def test_blog_jobs_defaults_and_dependencies(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.blog_assets import BRONZE_KEY, SILVER_KEYS
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.resources import ObservationResource

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: tuple(("silver_v2", name) for name in SILVER_KEYS),
    )
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    for name, keys in {
        "import_blog_bronze": {BRONZE_KEY},
        "load_blog_silver": set(SILVER_KEYS.values()),
        "blog_raw_to_silver": {BRONZE_KEY, *SILVER_KEYS.values()},
    }.items():
        job = loaded.resolve_job_def(name)
        assert job.asset_layer.executable_asset_keys == keys
        dg.validate_run_config(job, {})
    graph = loaded.resolve_asset_graph()
    assert (
        SILVER_KEYS["blog_articles_chunk"]
        in graph.get(SILVER_KEYS["blog_article_destinations"]).parent_keys
    )


def test_photo_credits_and_symbol_lines_keep_useful_text_and_headings():
    sections, counts = clean_sections(
        "<h2>Gợi ý lịch trình</h2><p>Miễn phí.<br>Ảnh: @quynhnhi.1010"
        "<br>---<br>🌴📷<br>Giá vé: 50.000 đồng</p>"
        "<p>(Ảnh: Internet)</p><p>Nguồn ảnh: Facebook</p>"
        "<p>Photo: @username</p><p>@username</p>"
        "<p>Chợ bán nhiều loại mắm. Ảnh: Báo Lao động</p>"
        "<p>Biển xanh (Ảnh: Internet)</p>"
        "<p>Đường đến Bình Lập – Ảnh: Kim Duy</p>"
        "<p>Gỏi cá Ảnh: @goi_ca</p>"
        "<p>Ảnh: Fb Ẩm thực TP. Vinh</p><p>Bún vịt.Ảnh: A. Phương</p>"
        "<p>Mở cửa từ 7h đến 18h\n...\nChụp ảnh: 20.000 đồng</p>",
        "Bình Định",
    )
    assert sections == [
        (
            "Gợi ý lịch trình",
            "Miễn phí.\n\nGiá vé: 50.000 đồng\n\nChợ bán nhiều loại mắm.\n\n"
            "Biển xanh\n\nĐường đến Bình Lập\n\nGỏi cá\n\nBún vịt.\n\n"
            "Mở cửa từ 7h đến 18h\n\nChụp ảnh: 20.000 đồng",
        )
    ]
    assert counts["removed_photo_credits"] == 11
    assert counts["removed_symbol_lines"] == 3


def test_remove_rating_and_taxonomy_but_keep_booking_advice():
    sections, _ = clean_sections(
        "<p>Giá vé: 50.000 đồng</p><p>Nên đặt khách sạn trước vào mùa cao điểm.</p>"
        "<p>Đặt khách sạn giá rẻ</p><p>Book phòng khách sạn trực tuyến</p>"
        "<a href='/map'>Bản đồ</a><strong>Theo iVIVU.com</strong>"
        "<img src='/plugins/wp-postratings/stars.gif'/><strong>2</strong>"
        "<strong>3,00</strong><a rel='category tag'>Nổi Bật 2</a>"
        "<a rel='tag'>ivivu.com</a>",
        "Kinh nghiệm du lịch",
    )
    assert sections == [
        (
            None,
            "Giá vé: 50.000 đồng\n\nNên đặt khách sạn trước vào mùa cao điểm."
            "\n\nBản đồ",
        )
    ]


def test_credit_does_not_consume_surrounding_prose():
    sections, _ = clean_sections(
        "<p>Biển xanh (Ảnh: Báo A) vào mùa hè.</p>"
        "<p>Chợ đêm. Ảnh: @abcNhững món ăn nào được yêu thích?</p>"
        "<p>Trong ảnh: du khách tham quan.</p>",
        "Bài viết",
    )
    assert sections[0][1].splitlines()[::2] == [
        "Biển xanh vào mùa hè.",
        "Chợ đêm. Những món ăn nào được yêu thích?",
        "Trong ảnh: du khách tham quan.",
    ]
