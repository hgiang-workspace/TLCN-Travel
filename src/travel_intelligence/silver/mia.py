"""Normalize pre-sectioned MIA articles without renumbering image references."""

import json
import re
from collections import Counter

from travel_intelligence.ingestion.mia import validate

from . import blog
from .normalization import _id
from .places import geography

TABLES = ("mia_articles_chunk", "mia_images")
PROMOTION = re.compile(
    r"(?=.*\bmia\.vn\b)(?=.*\b(?:vali|balo|túi xách)\b)"
    r"(?=.*\b(?:mua ngay|đặt mua|ưu đãi|giảm giá|sắm ngay|chọn mua)\b)",
    re.I,
)


def clean_content(section, counts):
    title = blog.normalized(section["section_title"] or "")
    paragraphs = []
    for raw in section["content"].splitlines():
        line = blog.normalized(raw)
        if not line:
            continue
        line = blog.clean_lines(line, counts)
        if not line or line.casefold() == title.casefold():
            continue
        if blog.RELATED_LINK.match(line) or blog.FOOTER.fullmatch(line):
            counts["removed_related_blocks"] += 1
            continue
        if len(line) < 700 and (
            blog.PROMO_START.match(line)
            or PROMOTION.match(line)
            or (blog.PROMO_BRAND.search(line) and blog.PROMO_ACTION.search(line))
        ):
            counts["removed_ad_blocks"] += 1
            continue
        if not paragraphs or paragraphs[-1] != line:
            paragraphs.append(line)
    return title or None, "\n\n".join(paragraphs)


def normalize(
    records,
    provinces,
    destinations,
    *,
    table=None,
    chunk_size=blog.CHUNK_SIZE,
    chunk_overlap=blog.CHUNK_OVERLAP,
):
    if chunk_size < 100 or not 0 <= chunk_overlap < chunk_size // 2:
        raise ValueError("Invalid chunk size or overlap")
    chunks, images, seen = [], [], set()
    counts = Counter()
    for row in records:
        item = json.loads(row["payload_json"])
        url = validate(item)
        if (
            row["source_id"],
            row["record_type"],
            row["source_record_id"],
            row["source_uri"],
        ) != ("mia", "article_observation", url, url) or url in seen:
            raise ValueError("Inconsistent or duplicate MIA observation")
        seen.add(url)
        province, destination = geography(item, provinces, destinations)
        article = _id("mia_article", url)
        counts["articles"] += 1
        counts["sections"] += len(item["sections"])
        if table != TABLES[0]:
            for image in item["images"]:
                images.append(
                    dict(
                        image_id=_id("mia_image", article, image["file"]),
                        article_id=article,
                        section_index=image["section"],
                        image_url=image["url"],
                        image_path=image["file"],
                        alt=image.get("alt"),
                    )
                )
                if image["section"] is None:
                    counts["images_without_section"] += 1
        if table == TABLES[1]:
            continue
        index = 0
        for section_index, section in enumerate(item["sections"], 1):
            title, text = clean_content(section, counts)
            for value in blog.split_section(text, chunk_size, chunk_overlap):
                index += 1
                chunks.append(
                    dict(
                        chunk_id=_id("mia_chunk", article, index),
                        article_id=article,
                        chunk_index=index,
                        section_index=section_index,
                        title=item["title"].strip(),
                        section_title=title,
                        content=value,
                        province_id=province,
                        destination_id=destination,
                        source_url=url,
                    )
                )
        if not index:
            counts["articles_without_content"] += 1
    tables = dict(zip(TABLES, (chunks, images), strict=True))
    if not seen or (table and not tables[table]):
        raise ValueError("Refusing empty MIA replacement")
    return tables, dict(counts)
