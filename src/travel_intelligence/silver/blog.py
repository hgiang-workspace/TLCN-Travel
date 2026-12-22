"""Clean article HTML conservatively, then chunk plain text by section."""

import json
import re
import unicodedata
from collections import Counter
from dataclasses import dataclass, field
from html.parser import HTMLParser
from urllib.parse import urlsplit

from travel_intelligence.ingestion.blog import (
    canonical_article_url,
    observation_id,
    timestamp,
    validate_record,
)
from travel_intelligence.silver.normalization import _id
from travel_intelligence.silver.places import geography

CHUNK_SIZE = 1500
CHUNK_OVERLAP = 200
TABLES = ("blog_articles_chunk", "blog_article_destinations")
VOID = {
    "area",
    "base",
    "br",
    "col",
    "embed",
    "hr",
    "img",
    "input",
    "link",
    "meta",
    "source",
    "track",
    "wbr",
}
IGNORE = {
    "script",
    "style",
    "noscript",
    "iframe",
    "form",
    "button",
    "svg",
    "img",
    "input",
    "nav",
    "footer",
    "aside",
}
BLOCKS = {"p", "li", "tr", "blockquote", "h1", "h2", "h3", "h4", "h5", "h6"}
HEADINGS = {"h1", "h2", "h3", "h4", "h5", "h6"}
PROMO_START = re.compile(
    r"^\W*(?:click\s+)?(?:đặt ngay|đặt phòng|gọi ngay|tham khảo ngay vé máy bay|"
    r"quan tâm và trao đổi với ivivu)\b",
    re.I,
)
PROMO_BRAND = re.compile(r"ivivu|1900\s*(?:1870|2087)", re.I)
PROMO_ACTION = re.compile(
    r"khuyến mãi|giảm giá|ưu đãi|đặt|tư vấn|giá (?:cực )?tốt", re.I
)
RELATED = re.compile(
    r"^\W*(?:xem thêm|tham khảo thêm)\s*(?:các\s+)?bài viết\s*:?$", re.I
)
RELATED_LINK = re.compile(r"^\W*(?:xem thêm|tham khảo thêm)\b", re.I)
FOOTER = re.compile(
    r"^(?:đánh giá bài viết này|tham khảo:\s*cẩm nang du lịch ivivu\.com)\s*[.!]?$",
    re.I,
)


INVISIBLE = str.maketrans("", "", "\ufeff\u200b\u2060\u00ad")
BOOKING_TAG = re.compile(
    r"^\W*(?:book|đặt)\s+(?:phòng\s+)?khách sạn"
    r"(?:\s+(?:giá rẻ|trực tuyến|online))?[.!…]*$",
    re.I,
)
# Some snapshots flatten the rating widget into image and numeric siblings.
RATING_WIDGET = re.compile(
    r"<img\b[^>]*?/wp-postratings/[^>]*>\s*"
    r"(?:<strong>\s*\d+(?:[.,]\d+)?\s*</strong>\s*){1,2}",
    re.I,
)
PHOTO_CREDIT = re.compile(
    r"(?:^|(?<=[.!?…])\s*|\s*[-–—|/,(]\s*|(?<=\w)(?=(?-i:Ảnh))"
    r"|\s+(?=(?-i:Ảnh)|@|nguồn ảnh|ảnh minh họa|ảnh\s*[:：]\s*@))"
    r"(?:📷|📸|@)?\s*\(?\s*(?:(?:nguồn\s+|hình\s+)?ảnh(?: minh họa)?"
    r"|photo(?:s| credit)?)\s*[:：]",
    re.I,
)
CAPTION = re.compile(r"^\[?chú thích ảnh\s*[:：]", re.I)
PHOTO_CONTEXT = re.compile(r"\b(?:chụp|máy|săn|trong|hình)\s*$", re.I)
END_CREDIT = re.compile(
    r"(?:theo\s+(?:ivivu\.com|(?-i:[A-ZĐÀ-Ý])[^,!?]{0,58}[^.,!?])"
    r"|(?:nguồn|tham khảo(?: nguồn)?)\s*:\s*"
    r"cẩm nang du lịch ivivu(?:\.com)?.*|từ khóa\s*:.*)",
    re.I,
)
PHOTO_HANDLE = re.compile(r"\(?\s*@[\w.-]+\s*\)?")


def clean_lines(value, counts):
    kept = []
    for line in value.splitlines():
        line = line.translate(INVISIBLE).strip()
        if not line:
            continue
        if BOOKING_TAG.fullmatch(line):
            counts["removed_ad_blocks"] += 1
            continue
        credit = PHOTO_CREDIT.search(line) if ":" in line or "：" in line else None
        if credit and PHOTO_CONTEXT.search(line[: credit.start()]):
            credit = None
        if CAPTION.match(line):
            counts["removed_photo_credits"] += 1
            continue
        if credit or PHOTO_HANDLE.fullmatch(line):
            counts["removed_photo_credits"] += 1
            if not credit:
                continue
            prefix = line[: credit.start()].rstrip()
            source = line[credit.end() :].strip()
            # Keep prose after a parenthesized credit or a separate sentence.
            suffix = ""
            if "(" in credit[0] and ")" in source:
                suffix = source.partition(")")[2].strip()
            else:
                # A handle may be glued to the next sentence in the source.
                sentence = re.search(
                    r"(?:^@[a-z0-9_.-]+|[.!?]\s+)(?=[A-ZĐÀ-Ỹ][^.!?]{15,}[.!?])",
                    source,
                )
                if sentence:
                    suffix = source[sentence.end() :]
            line = " ".join(filter(None, (prefix, suffix)))
            if not line:
                continue
        if not any(c.isalnum() for c in line):
            counts["removed_symbol_lines"] += 1
            continue
        kept.append(line)
    return "\n\n".join(kept)


@dataclass
class Element:
    tag: str
    children: list = field(default_factory=list)


class ArticleParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = Element("root")
        self.stack = [self.root]

    def handle_starttag(self, tag, attrs):
        node = Element(tag)
        # Parse taxonomy anchors into a detached subtree, leaving other links intact.
        if tag == "a" and "tag" in (dict(attrs).get("rel") or "").lower().split():
            self.stack.append(node)
            return
        self.stack[-1].children.append(node)
        if tag not in VOID:
            self.stack.append(node)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in VOID:
            self.handle_endtag(tag)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, 0, -1):
            if self.stack[index].tag == tag:
                del self.stack[index:]
                break

    def handle_data(self, data):
        self.stack[-1].children.append(data)


def normalized(value):
    value = unicodedata.normalize("NFC", value.translate(INVISIBLE))
    return re.sub(r"\s+", " ", value).strip()


def plain(node):
    if isinstance(node, str):
        return node
    if node.tag in IGNORE:
        return ""
    separator = " | " if node.tag == "tr" else " "
    return separator.join(plain(child) for child in node.children)


def inline_parts(node, bold=False, linked=False):
    if isinstance(node, str):
        yield node, bold, linked
    elif node.tag == "br":
        yield None
    elif node.tag not in IGNORE:
        for child in node.children:
            yield from inline_parts(
                child, bold or node.tag in {"strong", "b"}, linked or node.tag == "a"
            )


def formatted_blocks(node):
    lines = [[]]
    for part in inline_parts(node):
        if part is None:
            lines.append([])
        else:
            text, bold, linked = part
            for index, piece in enumerate(text.splitlines()):
                if index:
                    lines.append([])
                if normalized(piece):
                    lines[-1].append((piece, bold, linked))
    lines = [line for line in lines if line]
    if not lines:
        return
    first = normalized(" ".join(part[0] for part in lines[0]))
    # Bold prose and key/value facts are still body text, not section labels.
    heading = (
        all(part[1] for part in lines[0])
        and len(first) <= 140
        and any(char.isalpha() for char in first)
        and not first.endswith((".", "!", ";"))
        and ":" not in first.rstrip(":")
    )
    if heading:
        linked = sum(len(normalized(text)) for text, _, link in lines[0] if link)
        yield "strong_heading", first, linked >= len(first) * 0.7
        lines = lines[1:]
    if lines:
        value = "\n\n".join(
            normalized(" ".join(part[0] for part in line)) for line in lines
        )
        linked = sum(
            len(normalized(text))
            for line in lines
            for text, _, is_link in line
            if is_link
        )
        yield "p", value, linked >= len(value) * 0.7


def blocks(node):
    if isinstance(node, str):
        if normalized(node):
            yield "p", normalized(node), False
        return
    if node.tag in IGNORE:
        return
    if node.tag not in HEADINGS and any(
        child.tag in HEADINGS for child in descendants(node)
    ):
        for child in node.children:
            yield from blocks(child)
        return
    if node.tag in {"p", "strong", "b"}:
        yield from formatted_blocks(node)
        return
    if node.tag in BLOCKS:
        value = normalized(plain(node))
        if value:
            link_text = sum(
                len(normalized(plain(n))) for n in descendants(node) if n.tag == "a"
            )
            yield node.tag, value, link_text >= len(value) * 0.7
        return
    for child in node.children:
        yield from blocks(child)


def descendants(node):
    for child in node.children:
        if isinstance(child, Element):
            yield child
            yield from descendants(child)


def clean_sections(html, title):
    parser = ArticleParser()
    parser.feed(RATING_WIDGET.sub("", html))
    cleaned, sections, paragraphs = [], [], []
    headings, bold_headings = [], []
    related = False
    counts = Counter()
    previous = None
    for tag, value, mostly_linked in blocks(parser.root):
        counts["input_blocks"] += 1
        value = clean_lines(value, counts)
        if not value:
            continue
        if RELATED.fullmatch(value):
            related = True
            counts["removed_related_blocks"] += 1
            continue
        if len(value) < 700 and (
            PROMO_START.search(value)
            or PROMO_BRAND.search(value)
            and PROMO_ACTION.search(value)
        ):
            counts["removed_ad_blocks"] += 1
            continue
        if FOOTER.fullmatch(value):
            counts["removed_footer_blocks"] += 1
            continue
        if related:
            if mostly_linked and tag not in HEADINGS:
                counts["removed_related_blocks"] += 1
                continue
            related = False
        if mostly_linked and RELATED_LINK.search(value):
            counts["removed_related_blocks"] += 1
            continue
        is_heading = tag in HEADINGS or tag == "strong_heading"
        if not is_heading and (tag, value) == previous:
            counts["removed_duplicate_blocks"] += 1
            continue
        previous = None if is_heading else (tag, value)
        cleaned.append((tag, value))

    while cleaned and len(cleaned) > 1 and END_CREDIT.fullmatch(cleaned[-1][1]):
        cleaned.pop()
        counts["removed_footer_blocks"] += 1

    def flush():
        if paragraphs:
            path = [value for _, value in headings] + bold_headings
            sections.append((" > ".join(path) or None, "\n\n".join(paragraphs)))
            paragraphs.clear()

    for index, (tag, value) in enumerate(cleaned):
        if tag in HEADINGS:
            flush()
            bold_headings.clear()
            level = int(tag[1])
            headings = [(n, text) for n, text in headings if n < level]
            if not (tag == "h1" and value.casefold() == normalized(title).casefold()):
                headings.append((level, value))
        elif tag == "strong_heading":
            following = next(
                (kind for kind, _ in cleaned[index + 1 :] if kind != "strong_heading"),
                None,
            )
            if following is not None and following not in HEADINGS:
                if paragraphs:
                    flush()
                    bold_headings.clear()
                bold_headings.append(value)
            else:
                # An isolated bold fact/list entry has no established heading scope.
                paragraphs.append(value)
        else:
            paragraphs.append(value)
    flush()
    counts["clean_characters"] = sum(len(value) for _, value in sections)
    return sections, dict(counts)


def sentence_spans(value):
    abbreviations = {
        "tp",
        "q",
        "p",
        "ths",
        "th.s",
        "ts",
        "pgs",
        "gs",
        "bs",
        "ks",
        "v.v",
    }
    for paragraph in re.finditer(r"\S.*?(?=\n\s*\n|\Z)", value, re.S):
        start = paragraph.start()
        end = start + len(paragraph.group().rstrip())
        cursor = start
        for boundary in re.finditer(
            r"""([.!?…]+[”"')\]]*)(?:\s+|$)""", value[start:end]
        ):
            stop = start + boundary.end(1)
            token = re.search(r"[\w.]+$", value[start : start + boundary.start()])
            if (
                boundary.group(1) == "."
                and token
                and (
                    token.group().casefold() in abbreviations
                    or len(token.group()) == 1
                    and token.group().isalpha()
                )
            ):
                continue
            yield cursor, stop
            cursor = stop
            while cursor < end and value[cursor].isspace():
                cursor += 1
        if cursor < end:
            yield cursor, end


def split_section(value, size, overlap):
    paragraphs = [match.start() for match in re.finditer(r"\n\s*\n", value)] + [
        len(value)
    ]
    sentences = list(sentence_spans(value))
    start, previous_end = 0, 0
    while start < len(value):
        limit = min(start + size, len(value))
        ends = [end for end in paragraphs if previous_end < end <= limit]
        if not ends:
            ends = [end for _, end in sentences if previous_end < end <= limit]
        if ends:
            end = max(ends)
        else:
            # A single sentence exceeds the limit: fall back to words, then chars.
            end = value.rfind(" ", start, limit + 1)
            if end <= previous_end:
                end = limit
        chunk = value[start:end].strip()
        if chunk:
            yield chunk
        if end == len(value):
            return
        next_start = end
        if any(stop == end for _, stop in sentences):
            for begin, stop in reversed(sentences):
                if stop <= end and begin >= start and end - begin <= overlap:
                    next_start = begin
        following = next(
            ((begin, stop) for begin, stop in sentences if stop > end), None
        )
        if (
            following
            and following[1] - following[0] <= size
            and following[1] - next_start > size
        ):
            next_start = end
        previous_end, start = end, next_start
        while start < len(value) and value[start].isspace():
            start += 1


def normalize_blog(
    records,
    provinces,
    destinations,
    *,
    chunk_size=CHUNK_SIZE,
    chunk_overlap=CHUNK_OVERLAP,
):
    if type(chunk_size) is not int or chunk_size < 100:
        raise ValueError("chunk_size must be an integer >= 100 characters")
    if type(chunk_overlap) is not int or not 0 <= chunk_overlap < chunk_size // 2:
        raise ValueError("chunk_overlap must be >= 0 and less than half chunk_size")
    articles, associations = {}, set()
    quality = Counter()
    for row in records:
        quality["input_rows"] += 1
        if row["source_id"] != "blog" or row["record_type"] != "article_observation":
            raise ValueError("Expected blog/article_observation Bronze")
        payload = json.loads(row["payload_json"])
        validate_record(payload)
        url = canonical_article_url(payload["url"])
        if (
            row["source_record_id"] != observation_id(payload)
            or row["source_uri"] != url
        ):
            raise ValueError("Blog identity differs from its Bronze envelope")
        province, destination = geography(payload, provinces, destinations)
        aid = _id("blog_article", url)
        if destination is not None:
            associations.add((aid, province, destination))
        else:
            quality["unmapped_destination_rows"] += 1
        current = {
            "article_id": aid,
            "source": "ivivu"
            if urlsplit(url).hostname in {"www.ivivu.com", "ivivu.com"}
            else urlsplit(url).hostname,
            "source_url": url,
            "title": payload["title"].strip(),
            "html": payload["html"],
            "raw_text": payload["text"],
            "published_at": timestamp(payload["published_at"]).replace(tzinfo=None)
            if payload["published_at"] is not None
            else None,
        }
        observed = timestamp(payload["crawled_at"])
        if aid in articles:
            prior_time, prior = articles[aid]
            if observed == prior_time and current != prior:
                raise ValueError("Conflicting article contents at the same crawled_at")
            if observed < prior_time:
                continue
        articles[aid] = observed, current
    if not articles:
        raise ValueError("Blog Bronze snapshot is empty")
    chunks, kept = [], set()
    for aid, (_, article) in sorted(articles.items()):
        sections, counts = clean_sections(article["html"], article["title"])
        quality.update(counts)
        quality["raw_text_characters"] += len(article["raw_text"])
        index = 0
        for heading, value in sections:
            for content in split_section(value, chunk_size, chunk_overlap):
                index += 1
                chunks.append(
                    {
                        "chunk_id": _id("blog_chunk", aid, index),
                        "article_id": aid,
                        "chunk_index": index,
                        "source": article["source"],
                        "source_url": article["source_url"],
                        "title": article["title"],
                        "section_title": heading,
                        "content": content,
                        "published_at": article["published_at"],
                    }
                )
        if index:
            kept.add(aid)
        else:
            quality["articles_without_content"] += 1
    if not chunks:
        raise ValueError(
            "No blog content remains after cleaning; refusing empty replacement"
        )
    links = [
        {"article_id": aid, "province_id": pid, "destination_id": did}
        for aid, pid, did in sorted(associations)
        if aid in kept
    ]
    quality.update(
        articles=len(articles),
        articles_with_chunks=len(kept),
        chunks=len(chunks),
        destination_links=len(links),
    )
    return {"blog_articles_chunk": chunks, "blog_article_destinations": links}, dict(
        quality
    )
