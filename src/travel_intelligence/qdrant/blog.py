"""Shared retrieval for the blog CLI and Explore API."""

import os
import re
import unicodedata
from collections import defaultdict
from pathlib import Path

from travel_intelligence.gold.blog_search import normalized
from travel_intelligence.qdrant.indexing import MiniLMEmbedder
from travel_intelligence.qdrant.provisioning import (
    build_http_client,
    load_provisioning_configs,
)

ROOT = Path(__file__).resolve().parents[3]
NAME = "travel_blog_chunks_v1"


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


def lookup(
    client,
    vectors,
    limit,
    province=None,
    destination=None,
    entity_type=None,
    *,
    places_only=False,
):
    filters = [
        {"key": field, "match": {"value": value}}
        for field, value in [
            ("contexts[].province_id", province),
            ("contexts[].destination_id", destination),
            ("entities[].entity_type", entity_type),
        ]
        if value is not None
    ]
    query_filter = {"must": filters} if filters else {}
    if places_only:
        query_filter["must_not"] = [{"is_empty": {"key": "places"}}]
    best = {}
    for vec in vectors:
        hits = client.search_points(
            NAME,
            vec,
            limit=limit if places_only else limit * 6,
            query_filter=query_filter or None,
        )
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


def connect():
    config, embedding, fingerprint = load_provisioning_configs()
    env = {"QDRANT_URL": "http://localhost:6333", **os.environ}
    client = build_http_client(config, environ=env, timeout=30)
    client.health()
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


def place_detail(client, feature, province=None, destination=None):
    """Read full chunks for a feature, collapsing multiple indexed passages."""
    body = {
        "filter": {
            "must": [{"key": "places[].google_place_id", "match": {"value": feature}}]
        },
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
            places = [
                p
                for p in doc.pop("places", [])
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
        key=lambda item: (item[0]["match_priority"], item[1]["chunk_id"]),
    )
