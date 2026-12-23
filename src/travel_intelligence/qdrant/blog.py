"""Shared retrieval for the blog CLI and Explore API."""

import os
import re
import unicodedata
from collections import defaultdict
from difflib import get_close_matches
from pathlib import Path

from travel_intelligence.gold.blog_search import normalized
from travel_intelligence.qdrant.indexing import MiniLMEmbedder, point_id
from travel_intelligence.qdrant.provisioning import (
    build_http_client,
    load_provisioning_configs,
)

ROOT = Path(__file__).resolve().parents[3]
NAME = "travel_blog_chunks_v1"
CARD_TYPES = ("FOOD", "ACTIVITY", "SERVICE")


def options(client):
    contexts = {}
    kinds = set()
    body = {
        "limit": 512,
        "with_vector": False,
        "with_payload": ["contexts", "entities[].entity_type"],
    }
    while True:
        page = client._request("POST", f"/collections/{NAME}/points/scroll", body)[
            "result"
        ]
        for point in page["points"]:
            data = point["payload"]
            for ctx in data.get("contexts", []):
                contexts[ctx["destination_id"]] = ctx
            kinds.update(
                e["entity_type"]
                for e in data.get("entities", [])
                if e.get("entity_type")
            )
        if page["next_page_offset"] is None:
            return {"destinations": list(contexts.values()), "types": sorted(kinds)}
        body["offset"] = page["next_page_offset"]


def search(
    client, model, query, limit=5, province=None, destination=None, entity_type=None
):
    vectors = model.encode(model.chunks(query))
    return lookup(client, vectors, limit, province, destination, entity_type)


def entity_cards(doc, kinds, province=None, destination=None):
    """Reuse the card contract, keeping each registry ID scoped to its destination."""
    for entity in doc["entities"]:
        if entity["entity_type"] not in kinds:
            continue
        images = [p for p in entity.get("images") or [] if p and p.strip()]
        if not images or not entity["entity_text"].strip():
            continue
        for ctx in doc["contexts"]:
            if province and ctx["province_id"] != province:
                continue
            did = ctx["destination_id"]
            if destination is not None and did != destination:
                continue
            key = entity["entity_id"].removeprefix("sha256:")
            yield {
                **ctx,
                "google_place_id": f"entity-{did}-{key}",
                "entity_id": entity["entity_id"],
                "entity_type": entity["entity_type"],
                "name": entity["entity_text"],
                "images": images,
                "source_url": doc["source_url"],
                "rating": None,
                "address": None,
                "match_priority": 1,
            }


def lookup(
    client,
    vectors,
    limit,
    province=None,
    destination=None,
    entity_type=None,
    *,
    places_only=False,
    exclude_chunks=None,
    card_types=(),
    exact_ids=(),
):
    filters = [
        {"key": field, "match": {"value": value}}
        for field, value in [
            ("contexts[].province_id", province),
            ("contexts[].destination_id", destination),
        ]
        if value is not None
    ]
    if card_types:
        # Use the indexed tag, then check images on the same entity in entity_cards.
        filters.append(
            {"key": "entities[].entity_type", "match": {"any": list(card_types)}}
        )
    elif entity_type:
        match = (
            {"any": ["FOOD", "ACTIVITY", "TRANSPORT", "FACILITY"]}
            if entity_type == "OTHER"
            else {"value": entity_type}
        )
        filters.append({"key": "entities[].entity_type", "match": match})
    query_filter = {"must": filters} if filters else {}
    if places_only:
        query_filter["must_not"] = [{"is_empty": {"key": "places"}}]
    if exclude_chunks:
        query_filter.setdefault("must_not", []).append(
            {"key": "chunk_id", "match": {"any": exclude_chunks}}
        )
    best = {}
    for vec in vectors:
        hits = client.search_points(
            NAME,
            vec,
            limit=limit if places_only or card_types else limit * 6,
            query_filter=query_filter or None,
        )
        if exact_ids:
            exact_filter = {
                "must": [
                    *filters,
                    {"key": "entities[].entity_id", "match": {"any": list(exact_ids)}},
                ]
            }
            hits = [
                *hits,
                *client.search_points(
                    NAME, vec, limit=limit, query_filter=exact_filter
                ),
            ]
        for hit in hits:
            doc = hit["payload"]
            if (
                province
                and destination is not None
                and not any(
                    ctx["province_id"] == province
                    and ctx["destination_id"] == destination
                    for ctx in doc["contexts"]
                )
            ):
                continue
            key = doc["chunk_id"]
            if key not in best or hit["score"] > best[key]["score"]:
                if card_types:
                    cards = list(entity_cards(doc, card_types, province, destination))
                    if cards:
                        best[key] = {**doc, "score": hit["score"], "places": cards}
                    continue
                places = {}
                for place in sorted(
                    doc.get("places", []),
                    key=lambda p: (
                        p["match_priority"],
                        not p["images"],
                        -len(p["name"] or ""),
                    ),
                ):
                    if (
                        province
                        and place["province_id"] != province
                        or destination is not None
                        and place["destination_id"] != destination
                    ):
                        continue
                    places.setdefault(place["google_place_id"], place)
                best[key] = {
                    **doc,
                    "score": hit["score"],
                    "places": list(places.values()),
                }
    return sorted(best.values(), key=lambda x: -x["score"])[:limit]


def blog_client(config):
    env = {"QDRANT_URL": "http://localhost:6333", **os.environ}
    client = build_http_client(config, environ=env, timeout=30)
    client.health()
    return client


def connect():
    config, embedding, fingerprint = load_provisioning_configs()
    client = blog_client(config)
    os.environ.setdefault("OMP_NUM_THREADS", "5")
    os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")
    return (
        client,
        MiniLMEmbedder(embedding, fingerprint, ROOT),
        config["indexing"]["batch_size"],
    )


def place_key(place):
    return (place["google_place_id"], place["province_id"], place["destination_id"])


def place_aliases(db):
    aliases = defaultdict(set)
    for row in db.fetch_all("""
        SELECT google_place_id, province_id, destination_id, source_entity_ids
        FROM travel.silver_v2.googlemap_attractions
    """):
        aliases[place_key(row)].update(row["source_entity_ids"])
    return aliases


def contains_name(text, name):
    return bool(name and re.search(r"(?<!\w)" + re.escape(name) + r"(?!\w)", text))


def search_name(value):
    return re.sub(r"[\W_]+", " ", normalized(value)).strip()


def without_accents(value):
    decomposed = unicodedata.normalize("NFD", value.replace("đ", "d"))
    return "".join(c for c in decomposed if not unicodedata.combining(c))


def geography_names(database):
    """Index Gold names, keeping province-wide searches open to all destinations."""
    names = defaultdict(set)
    for row in database.fetch_all("""
        SELECT p.province_id, p.name AS province_name,
               d.destination_id, d.name AS destination_name, d.destination_type
        FROM travel.gold_v2.province p
        LEFT JOIN travel.gold_v2.destination d ON d.province_id = p.province_id
        WHERE p.valid_to IS NULL
    """):
        pid = row["province_id"]
        names[without_accents(search_name(row["province_name"]))].add((pid, None))
        if row["destination_name"] and row["destination_type"] != "province":
            name = without_accents(search_name(row["destination_name"]))
            names[name].add((pid, row["destination_id"]))
    return names


def geographic_query(query, names):
    """Resolve whole words, preferring longer names and declining ambiguous matches."""
    original = query.strip()
    words = search_name(original).split()
    folded = [without_accents(word) for word in words]
    matches = []
    width = max((len(name.split()) for name in names), default=0)
    start = 0
    while start < len(words):
        for end in range(min(start + width, len(words)), start, -1):
            name = " ".join(folded[start:end])
            if name in names:
                matches.append((start, end, name))
                start = end
                break
        else:
            start += 1
    if not matches:
        # Only a unique, near-exact multiword suffix may supply a typo correction.
        for size in range(min(width, len(words)), 1, -1):
            suffix = " ".join(folded[-size:])
            if len(suffix) < 8:
                continue
            close = get_close_matches(suffix, names, n=2, cutoff=0.93)
            if len(close) == 1 and len(close[0].split()) == size:
                matches.append((len(words) - size, len(words), close[0]))
                break
    if not matches:
        return original, None, None
    locations = set().union(*(names[name] for _, _, name in matches))
    provinces = {pid for pid, _ in locations}
    destinations = {did for _, did in locations if did is not None}
    if len(provinces) != 1 or len(destinations) > 1:
        return original, None, None
    for start, end, _ in reversed(matches):
        if start and words[start - 1] in {"ở", "tại", "tỉnh"}:
            start -= 1
        del words[start:end]
    return " ".join(words) or original, provinces.pop(), next(iter(destinations), None)


def name_priority(query, folded_query, primary, names):
    if not folded_query:
        return 0
    primary = search_name(primary)
    if primary == query:
        return 5
    if without_accents(primary) == folded_query:
        return 4
    terms = {without_accents(search_name(name)) for name in names}
    terms.discard("")
    if folded_query in terms:
        return 3
    if any(contains_name(folded_query, term) for term in terms):
        return 2
    if any(contains_name(term, folded_query) for term in terms):
        return 1
    return 0


def place_ranking(rows, query, aliases, *, prefer_names=False):
    """Score the best passage per feature, counting each supporting article once."""
    query = normalized(query)
    phrase = search_name(query)
    folded_query = without_accents(phrase)
    priorities = defaultdict(int)
    groups = defaultdict(dict)
    for hit in rows:
        section = normalized((hit["section_title"] or "").split(">")[-1])
        passage = normalized(hit["passage"])
        entities = {
            e["entity_id"]: normalized(e["entity_text"])
            for e in hit["entities"]
            if e["entity_type"] == "ATTRACTION"
        }
        semantic = 65 * max(0, min(1, hit["score"]))
        for place in hit["places"]:
            names = {normalized(place["name"])}
            names.update(normalized(alias) for alias in place.get("aliases", ()))
            names.update(
                entities[e] for e in aliases.get(place_key(place), ()) if e in entities
            )
            names.discard("")
            if prefer_names:
                feature = place["google_place_id"]
                priorities[feature] = max(
                    priorities[feature],
                    name_priority(phrase, folded_query, place["name"], names),
                )
            # Gold priority refers to the whole chunk, which may span several passages.
            if section in names:
                strength = 20
            elif any(contains_name(section, n) for n in names):
                strength = 16
            elif any(contains_name(passage, n) for n in names):
                strength = 10
            else:
                strength = 0
            groups[place["google_place_id"]][hit["chunk_id"]] = {
                "chunk_id": hit["chunk_id"],
                "article_id": hit["article_id"],
                "semantic": semantic,
                "strength": strength,
                "named": any(contains_name(query, n) for n in names),
            }

    result = []
    for feature, chunks in groups.items():
        mentions = sorted(
            chunks.values(),
            key=lambda m: (-(m["semantic"] + m["strength"]), m["chunk_id"]),
        )
        top = mentions[0]
        articles = {m["article_id"] for m in mentions if m["strength"]}
        bonus = min(5, max(0, len(articles) - 1) * 2.5)
        name_bonus = 10 if any(m["named"] for m in mentions) else 0
        result.append(
            {
                "google_place_id": feature,
                "score": round(
                    top["semantic"] + top["strength"] + bonus + name_bonus, 4
                ),
                "semantic": round(top["semantic"], 2),
                "strength": top["strength"],
                "article_count": len(articles),
                "bonus": bonus,
                "name_bonus": name_bonus,
                "chunks": [m["chunk_id"] for m in mentions],
            }
        )
    return sorted(
        result,
        key=lambda r: (
            -priorities[r["google_place_id"]],
            -r["score"],
            -r["semantic"],
            r["google_place_id"],
        ),
    )


def place_page(hits, ranking, offset, limit):
    """Page ranked Maps IDs, keeping each result tied to its strongest chunk."""
    places = {
        (hit["chunk_id"], place["google_place_id"]): place
        for hit in hits
        for place in hit["places"]
    }
    items = []
    for rank in ranking[offset : offset + limit]:
        primary = rank["chunks"][0]
        items.append(
            {"place": places[primary, rank["google_place_id"]], "primary": primary}
        )
    return {"items": items, "total": len(ranking)}


def _interest_ids(doc):
    return {
        entity["entity_id"]
        for entity in doc["entities"]
        if entity["entity_type"] in {"FOOD", "ACTIVITY", "SERVICE"}
    }


def similar_places(client, feature, province=None, destination=None, primary=None):
    """Compare the strongest chunks within one verified geographic context."""
    matches = place_detail(client, feature, province, destination)
    if not matches:
        return []
    if primary:
        matches.sort(key=lambda item: item[1]["chunk_id"] != primary)
    _, pid, did = place_key(matches[0][0])
    if not pid or did is None:
        return []
    chunks = [
        doc["chunk_id"]
        for place, doc in matches
        if place_key(place) == (feature, pid, did)
    ]
    seeds = client.retrieve_points(
        NAME, [point_id(NAME, "blog", key, 0) for key in chunks[:3]]
    )
    best = {}
    for seed in seeds:
        if not any(
            place_key(p) == (feature, pid, did) for p in seed["payload"]["places"]
        ):
            continue
        interests = _interest_ids(seed["payload"])
        hits = lookup(
            client,
            [seed["vector"]],
            100,
            pid,
            did,
            places_only=True,
            exclude_chunks=chunks,
        )
        for hit in hits:
            # Another place mentioned in the very same passage is not a new match.
            if hit["chunk_id"] in chunks:
                continue
            other = _interest_ids(hit)
            overlap = len(interests & other) / max(1, len(interests | other))
            score = 0.7 * max(0, min(1, hit["score"])) + 0.3 * overlap
            for place in hit["places"]:
                key = place["google_place_id"]
                if key == feature or not place["name"] or score <= 0:
                    continue
                rank = (
                    -score,
                    place["match_priority"],
                    not place["images"],
                    hit["chunk_id"],
                )
                if key not in best or rank < best[key][0]:
                    best[key] = (rank, {"place": place, "primary": hit["chunk_id"]})
    return [best[k][1] for k in sorted(best, key=lambda k: (best[k][0], k))[:6]]


def place_detail(client, feature, province=None, destination=None):
    """Read full chunks for a feature, collapsing multiple indexed passages."""
    entity = feature.startswith("entity-")
    if entity:
        _, did, key = feature.split("-", 2)
        if destination is not None and int(did) != destination:
            return []
        destination = int(did)
        filters = [
            {"key": "entities[].entity_id", "match": {"value": "sha256:" + key}},
            {"key": "contexts[].destination_id", "match": {"value": destination}},
        ]
    else:
        filters = [{"key": "places[].google_place_id", "match": {"value": feature}}]
    body = {
        "filter": {"must": filters},
        "limit": 64,
        "with_payload": [
            "chunk_id",
            "title",
            "section_title",
            "source_url",
            "content",
            "contexts",
            "entities",
            "places",
        ],
        "with_vector": False,
    }
    chunks = {}
    while True:
        page = client._request("POST", f"/collections/{NAME}/points/scroll", body)[
            "result"
        ]
        for point in page["points"]:
            doc = point["payload"]
            if doc["chunk_id"] in chunks:
                continue
            # All three constraints must hold on the same place in a multi-place chunk.
            candidates = doc.pop("places", [])
            if entity:
                candidates = entity_cards(doc, CARD_TYPES, province, destination)
            places = [
                p
                for p in candidates
                if p["google_place_id"] == feature
                and (not province or p["province_id"] == province)
                and (destination is None or p["destination_id"] == destination)
            ]
            if not places:
                continue
            place = min(places, key=lambda p: (p["match_priority"], not p["images"]))
            contexts = {(p["province_id"], p["destination_id"]) for p in places}
            doc["contexts"] = [
                c
                for c in doc["contexts"]
                if (c["province_id"], c["destination_id"]) in contexts
            ]
            chunks[doc["chunk_id"]] = (place, doc)
        if page["next_page_offset"] is None:
            break
        body["offset"] = page["next_page_offset"]
    return sorted(
        chunks.values(),
        key=lambda item: (
            item[0]["match_priority"],
            not item[0]["images"],
            item[1]["chunk_id"],
        ),
    )
