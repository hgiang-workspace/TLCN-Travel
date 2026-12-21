"""Link only registry aliases observed in the same geographic context."""

import unicodedata
from collections import defaultdict


def normalized(text):
    return " ".join(unicodedata.normalize("NFC", text or "").casefold().split())


def priority(section, content, names):
    heading = normalized((section or "").split(">")[-1])
    terms = {normalized(name) for name in names if name}
    terms.discard("")
    if heading in terms:
        return 1
    if any(t in heading for t in terms):
        return 2
    if any(t in normalized(content) for t in terms):
        return 3
    return 4


def links(chunks, contexts, mentions, registry, places):
    by_article = defaultdict(set)
    for c in contexts:
        by_article[c.article_id].add((c.province_id, c.destination_id))
    by_name = {
        r.normalized_name: r.entity_id
        for r in registry
        if r.entity_type == "ATTRACTION"
    }
    by_chunk = {c.chunk_id: c for c in chunks}
    candidates = defaultdict(list)
    for place in places:
        for alias in place.source_entity_ids:
            candidates[alias, place.province_id, place.destination_id].append(place)
    found = {}
    for m in mentions:
        if m.entity_type != "ATTRACTION":
            continue
        c = by_chunk[m.chunk_id]
        eid = by_name[normalized(m.entity_text)]
        for pid, did in by_article[c.article_id]:
            for p in candidates[eid, pid, did]:
                key = (m.chunk_id, eid, p.google_place_id, pid, did)
                rank = priority(c.section_title, c.content, [m.entity_text, p.name])
                found[key] = min(found.get(key, 4), rank)
    return [(*key, value) for key, value in sorted(found.items())]
