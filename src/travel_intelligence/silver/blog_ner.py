"""Validate complete NER exports against the original Unicode chunk fields."""

import hashlib
import json
import logging
import re
import unicodedata
from collections import Counter, defaultdict

from travel_intelligence.silver.normalization import _id

MENTIONS = "blog_chunk_entities"
REGISTRY = "entity_registry"
LINKS = ("province_id", "destination_id", "place_id")


def nonblank(value):
    return isinstance(value, str) and bool(value.strip())


def mention(item, chunk):
    if not isinstance(item, dict):
        raise ValueError("Expected an entity object")
    source = item.get("source")
    if source not in ("content", "section_title"):
        raise ValueError("Invalid source")
    text, kind = item.get("entity_text"), item.get("entity_type")
    if not nonblank(text) or not nonblank(kind) or kind != kind.strip():
        raise ValueError("Invalid entity_text or entity_type")
    start, end = item.get("start_offset"), item.get("end_offset")
    original = chunk[source] or ""
    if (
        type(start) is not int
        or type(end) is not int
        or not 0 <= start < end <= len(original)
        or original[start:end] != text
    ):
        raise ValueError(
            f"Invalid {source} offsets [{start}, {end}) or mismatched text"
        )
    confidence = item.get("confidence")
    if confidence is not None:
        if type(confidence) not in (float, int) or not 0 <= confidence <= 1:
            raise ValueError("Invalid confidence")
        confidence = float(confidence)
    return dict(
        entity_text=text,
        entity_type=kind,
        source=source,
        start_offset=start,
        end_offset=end,
        confidence=confidence,
    )


TAG = re.compile(r"<(/?)([A-Z][A-Z0-9_]*)>")
LOG = logging.getLogger(__name__)


def inline_entities(markup, original, source, key):
    if not isinstance(markup, str):
        raise ValueError(f"Expected annotated string for {source}")
    parts, spans = [], []
    opened = None
    cursor = position = 0
    for tag in TAG.finditer(markup):
        literal = markup[cursor : tag.start()]
        parts.append(literal)
        position += len(literal)
        cursor = tag.end()
        closing, kind = tag.groups()
        if not closing:
            if opened is not None:
                raise ValueError(f"Nested annotation in {source}")
            opened = kind, position
        else:
            if opened is None:
                raise ValueError(f"Unexpected closing tag in {source}")
            label, start = opened
            if label != kind:
                LOG.warning(
                    "%s %s: closing %s differs, using opening %s",
                    key,
                    source,
                    kind,
                    label,
                )
            if label == "BESTTIME":
                LOG.warning("%s %s: normalizing BESTTIME to BEST_TIME", key, source)
                label = "BEST_TIME"
            spans.append((label, start, position))
            opened = None
    if opened is not None:
        raise ValueError(f"Unclosed annotation in {source}")
    plain = "".join(parts) + markup[cursor:]
    # Allow a single omitted separator only when the rest matches Silver exactly.
    gap = len(original)
    if plain != original:
        gap = next(
            (i for i, (a, b) in enumerate(zip(original, plain)) if a != b),
            min(len(plain), len(original)),
        )
        if (
            len(original) != len(plain) + 1
            or original[gap] not in " ."
            or original[gap + 1 :] != plain[gap:]
        ):
            raise ValueError(f"Annotated {source} differs from Silver for {key}")
        LOG.warning("%s %s: restoring Silver separator at %d", key, source, gap)
    for label, start, end in spans:
        start += int(start >= gap)
        end += int(end > gap)
        yield dict(
            entity_text=original[start:end],
            entity_type=label,
            source=source,
            start_offset=start,
            end_offset=end,
        )


def from_annotation(record, chunk):
    if record.get("annotation_status") != "verified":
        raise ValueError("Expected verified annotation")
    entities = []
    for field, source in (
        ("annotated_title", "section_title"),
        ("annotated_text", "content"),
    ):
        original = chunk[source] or ""
        if field not in record or (
            source in record and (record[source] or "") != original
        ):
            raise ValueError(f"Missing {field} or stale {source}")
        markup = record[field]
        if markup is None and not original:
            continue
        entities.extend(inline_entities(markup, original, source, record["chunk_id"]))
    return dict(label_source="annotation", model_version=None, entities=entities)


def mia_signature(chunk):
    fields = [chunk["article_id"], chunk["section_title"] or "", chunk["content"]]
    return hashlib.sha256(json.dumps(fields, ensure_ascii=False).encode()).digest()


def mia_batches(lines, signatures, annotated, batch_size=10000):
    """Validate the embedded text against Silver before interpreting offsets."""
    if not signatures:
        raise ValueError("Empty mia_articles_chunk")
    remaining = set(signatures)
    batch = []
    for number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
            key = record["chunk_id"]
            if key not in remaining or key in annotated:
                raise ValueError(f"Unknown, duplicate or protected MIA chunk {key}")
            if mia_signature(record) != signatures[key]:
                raise ValueError(f"Stale MIA text for {key}")
            remaining.remove(key)
            spans = {}
            if not isinstance(record["entities"], list):
                raise ValueError("Expected entities array")
            for item in record["entities"]:
                if item.get("chunk_id", key) != key:
                    raise ValueError("Mismatched entity chunk_id")
                if item.get("source") == "heading":
                    item["source"] = "section_title"
                entity = mention(item, record)
                span = tuple(
                    entity[k]
                    for k in ("source", "start_offset", "end_offset", "entity_type")
                )
                if span in spans:
                    LOG.warning(
                        "Duplicate MIA span %s %s, keeping highest confidence",
                        key,
                        span,
                    )
                    old = spans[span]["confidence"]
                    new = entity["confidence"]
                    if new is None or (old is not None and old >= new):
                        continue
                spans[span] = entity
            batch.extend(
                dict(entity, chunk_id=key, label_source="inference", model_version=None)
                for entity in spans.values()
            )
            if len(batch) >= batch_size:
                yield batch
                batch = []
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ValueError(f"MIA JSONL line {number}: {exc}") from exc
    if remaining:
        raise ValueError(f"Missing {len(remaining)} MIA chunks")
    if batch:
        yield batch


def validate(lines, chunks, annotated=()):
    if not chunks:
        raise ValueError("Empty blog_articles_chunk")
    seen = set()
    rows = []
    empty_annotations = set()
    for number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
            if not isinstance(record, dict):
                raise ValueError("Expected a JSON object")
            key = record.get("chunk_id")
            if not nonblank(key) or key not in chunks or key in seen:
                raise ValueError(f"Unknown or duplicate chunk_id {key}")
            if "entities" not in record and "annotated_text" in record:
                record = from_annotation(record, chunks[key])
            label = record.get("label_source")
            model = record.get("model_version")
            if label not in ("annotation", "inference"):
                raise ValueError("Invalid label_source")
            if model is not None and not nonblank(model):
                raise ValueError("Invalid model_version")
            if label == "inference" and key in annotated:
                raise ValueError(f"Refusing to overwrite annotation for {key}")
            if not isinstance(record.get("entities"), list):
                raise ValueError("Expected entities array, use [] for no mentions")
            seen.add(key)
            if not record["entities"] and label == "annotation":
                empty_annotations.add(key)
            spans = set()
            for item in record["entities"]:
                entity = mention(item, chunks[key])
                span = (
                    entity["source"],
                    entity["start_offset"],
                    entity["end_offset"],
                    entity["entity_type"],
                )
                if span in spans:
                    raise ValueError(f"Duplicate mention for {key}: {span}")
                spans.add(span)
                rows.append(
                    dict(
                        chunk_id=key, **entity, label_source=label, model_version=model
                    )
                )
        except ValueError as exc:
            raise ValueError(f"NER JSONL line {number}: {exc}") from exc
    missing = chunks.keys() - seen
    if missing:
        raise ValueError(f"Missing {len(missing)} chunks, first: {min(missing)}")
    return rows, sorted(empty_annotations)


def registry(records, existing=()):
    variants = defaultdict(Counter)
    for item in records:
        name = " ".join(unicodedata.normalize("NFC", item["entity_text"]).split())
        variants[item["entity_type"], name.casefold()][name] += 1

    # Preserve confirmed links even if a later model omits a linked name.
    result = {}
    for row in existing:
        key = row["entity_id"]
        if key != _id("blog_entity", row["entity_type"], row["normalized_name"]):
            raise ValueError(f"Unexpected registry identity {key}")
        if any(row[field] is not None for field in LINKS):
            if key in result:
                raise ValueError(f"Duplicate linked identity {key}")
            result[key] = row
    for (kind, normalized), counts in variants.items():
        key = _id("blog_entity", kind, normalized)
        links = {field: result.get(key, {}).get(field) for field in LINKS}
        result[key] = dict(
            entity_id=key,
            entity_type=kind,
            normalized_name=normalized,
            entity_name=min(counts, key=lambda s: (-counts[s], s)),
            **links,
        )
    return list(result.values())
