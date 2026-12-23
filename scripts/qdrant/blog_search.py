"""Index Blog Silver in Qdrant and retrieve Vietnamese passages without an LLM."""

import argparse
import fcntl
import hashlib
import json
import re
import sys
import tempfile
from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from travel_intelligence.api.config import ApiSettings  # noqa: E402
from travel_intelligence.api.database import TrinoDatabase  # noqa: E402
from travel_intelligence.gold.blog_search import normalized, priority  # noqa: E402
from travel_intelligence.qdrant.blog import (  # noqa: E402
    NAME,
    blog_client,
    connect,
    contains_name,
    search,
    search_name,
    without_accents,
)
from travel_intelligence.qdrant.indexing import point_id, upsert_with_retry  # noqa: E402
from travel_intelligence.qdrant.provisioning import (  # noqa: E402
    _schema_type,
    load_provisioning_configs,
)

PAYLOAD_INDEXES = {
    "contexts[].destination_id": "integer",
    "contexts[].province_id": "keyword",
    "entities[].entity_type": "keyword",
    "entities[].entity_id": "keyword",
    "places[].google_place_id": "keyword",
    "chunk_id": "keyword",
}


def ensure_payload_indexes(client):
    collection = client.collection(NAME)
    if collection is None:
        raise ValueError(f"Missing collection {NAME}")
    schema = collection.get("payload_schema", {})
    missing = []
    for field, kind in PAYLOAD_INDEXES.items():
        if field not in schema:
            missing.append(field)
        elif _schema_type(schema[field]) != kind:
            raise ValueError(f"Incompatible payload index {field}, expected {kind}")
    for field in missing:
        client.payload_index(NAME, field, PAYLOAD_INDEXES[field])
    return missing


def snapshots(db):
    tables = (
        "silver_v2.blog_articles_chunk",
        "silver_v2.mia_articles_chunk",
        "silver_v2.mia_images",
        "silver_v2.blog_article_destinations",
        "silver_v2.blog_chunk_entities",
        "silver_v2.entity_registry",
        "silver_v2.googlemap_attractions",
        "gold_v2.blog_chunk_attractions",
        "gold_v2.blog_entity_mapping",
        "gold_v2.province",
        "gold_v2.destination",
    )
    parts = []
    for table in tables:
        schema, name = table.split(".")
        parts.append(
            f"""SELECT '{table}' AS t,snapshot_id
                FROM travel.{schema}."{name}$refs" WHERE name='main'"""
        )
    pins = {
        r["t"]: str(r["snapshot_id"]) for r in db.fetch_all(" UNION ALL ".join(parts))
    }
    if len(pins) != len(tables):
        raise ValueError("Materialize Blog, Maps and Gold mapping first")
    return pins


def image_names(url):
    stem = Path(unquote(urlsplit(url or "").path)).stem
    name = without_accents(search_name(stem))
    # Keep meaningful numbers (e.g. Quận 8) alongside timestamp/sequence variants.
    base = re.sub(r" \d{9,}$", "", name)
    return {name, base, re.sub(r" \d{1,3}$", "", base)} - {""}


def mia_places(doc, linked, photos, *, resolved_only=False):
    """Scope synthetic MIA keys to the destination."""
    (geo,) = doc["contexts"]
    section = doc["section_index"]
    heading = search_name(doc["section_title"])
    in_heading = [
        e
        for e in doc["entities"]
        if contains_name(heading, search_name(e["entity_text"]))
    ]
    local = [p for p in photos if p["section_index"] == section]
    other = [p for p in photos if p["section_index"] != section]
    ordered = local + other
    doc["section_images"] = [p["path"] for p in local]
    matched = set()
    for entity in doc["entities"]:
        term = search_name(entity["entity_text"])
        if not term:
            continue
        slug = without_accents(term)
        paths = list(
            dict.fromkeys(
                p["path"]
                for p in ordered
                if slug in p["names"]
                or p["alt"] == term
                or (p["section_index"] == section and contains_name(p["alt"], term))
            )
        )
        if paths:
            entity["images"] = paths
            matched.update(paths)
    if len(in_heading) == 1 and not in_heading[0].get("images"):
        remaining = [path for path in doc["section_images"] if path not in matched]
        if remaining:
            in_heading[0]["images"] = remaining
    for entity in doc["entities"]:
        if entity["entity_type"] != "ATTRACTION":
            continue
        paths = entity.get("images", [])
        if not paths:
            continue
        name = entity["entity_text"]
        eid = entity["entity_id"]
        if eid in linked:
            for place in linked[eid]:
                place["images"] = list(
                    dict.fromkeys([*(place.get("images") or ()), *paths])
                )
            continue
        if resolved_only:
            continue
        identity = point_id("mia", geo["province_id"], eid, geo["destination_id"])
        doc["places"].append(
            dict(
                google_place_id="mia-" + identity,
                entity_id=eid,
                province_id=geo["province_id"],
                destination_id=geo["destination_id"],
                name=name,
                address=None,
                latitude=None,
                longitude=None,
                rating=None,
                source_url=doc["source_url"],
                images=paths,
                match_priority=priority(doc["section_title"], doc["content"], [name]),
            )
        )


def documents(db):
    registry = {
        (r["entity_type"], r["normalized_name"]): r["entity_id"]
        for r in db.fetch_all("""
            SELECT entity_type, normalized_name, entity_id
            FROM travel.silver_v2.entity_registry
        """)
    }
    photos = defaultdict(list)
    for image in db.fetch_all("""
        SELECT article_id,section_index,image_path,image_url,alt
        FROM travel.silver_v2.mia_images ORDER BY image_path
    """):
        if image["image_path"] and image["image_path"].strip():
            photos[image["article_id"]].append(
                dict(
                    section_index=image["section_index"],
                    path="mia/" + image["image_path"],
                    names=image_names(image["image_url"]),
                    alt=search_name(image["alt"]),
                )
            )
    if not photos:
        raise ValueError("Missing MIA images")
    aliases = {}
    for row in db.fetch_all("""
        SELECT b.canonical_entity_id,
               array_sort(array_agg(DISTINCT r.entity_name)) AS names
        FROM travel.gold_v2.blog_entity_mapping b
        JOIN travel.silver_v2.entity_registry r ON b.entity_id=r.entity_id
        WHERE b.match_score>0
        GROUP BY 1
    """):
        aliases[row["canonical_entity_id"]] = [
            name for name in row["names"] if len(name.split()) > 1
        ]
    if not aliases or not registry:
        raise ValueError("Materialize NER and Gold mapping before indexing")
    total = db.fetch_all("""
        SELECT (SELECT count(*) FROM travel.silver_v2.mia_articles_chunk) +
               (SELECT count(*) FROM travel.silver_v2.blog_articles_chunk) AS n
    """)[0]["n"]
    # Keep Trino cursors closed during embedding.
    seen = 0
    for digit in "0123456789abcdef":
        prefix = ("sha256:" + digit + "%",)
        records = {}
        for row in db.fetch_all(
            """
            WITH chunks AS (
                SELECT c.chunk_id,c.article_id,c.title,c.section_title,c.content,
                       c.source,c.source_url,m.province_id,m.destination_id,
                       NULL AS section_index
                FROM travel.silver_v2.blog_articles_chunk c
                LEFT JOIN travel.silver_v2.blog_article_destinations m
                  ON m.article_id=c.article_id
                UNION ALL
                SELECT chunk_id,article_id,title,section_title,content,'mia',source_url,
                       province_id,destination_id,section_index
                FROM travel.silver_v2.mia_articles_chunk
            )
            SELECT c.*,p.name AS province_name,d.name AS destination_name FROM chunks c
            LEFT JOIN travel.gold_v2.destination d
              ON d.destination_id=c.destination_id AND d.province_id=c.province_id
            LEFT JOIN travel.gold_v2.province p
              ON p.province_id=c.province_id AND p.valid_to IS NULL
            WHERE c.chunk_id LIKE ? ORDER BY c.chunk_id,c.destination_id
        """,
            prefix,
        ):
            geo = {
                k: row.pop(k)
                for k in (
                    "province_id",
                    "province_name",
                    "destination_id",
                    "destination_name",
                )
            }
            if row["source"] != "mia":
                row.pop("section_index")
            doc = records.setdefault(
                row["chunk_id"], dict(row, contexts=[], entities=[], places=[])
            )
            if geo["destination_id"] is not None:
                if not geo["province_name"] or not geo["destination_name"]:
                    raise ValueError(f"Unresolved geographic context: {geo}")
                if geo not in doc["contexts"]:
                    doc["contexts"].append(geo)
        for row in db.fetch_all(
            """
            SELECT DISTINCT chunk_id,entity_type,entity_text
            FROM travel.silver_v2.blog_chunk_entities
            WHERE chunk_id LIKE ? ORDER BY 1,2,3
        """,
            prefix,
        ):
            doc = records[row.pop("chunk_id")]
            eid = registry[row["entity_type"], normalized(row["entity_text"])]
            if not any(e["entity_id"] == eid for e in doc["entities"]):
                doc["entities"].append(dict(row, entity_id=eid))
        places = defaultdict(list)
        for place in db.fetch_all(
            """
            SELECT b.chunk_id,b.entity_id,b.canonical_entity_id,b.google_place_id,
                   b.province_id,b.destination_id,b.canonical_name AS name,
                   g.address,g.latitude,g.longitude,g.rating,g.images,g.source_url
            FROM travel.gold_v2.blog_entity_mapping b
            LEFT JOIN travel.silver_v2.googlemap_attractions g
              ON b.google_place_id=g.google_place_id AND b.province_id=g.province_id
              AND b.destination_id=g.destination_id
            WHERE b.chunk_id LIKE ? AND b.match_score>0
            ORDER BY b.chunk_id,b.canonical_entity_id,b.entity_id,g.source_url
        """,
            prefix,
        ):
            key = place.pop("chunk_id")
            doc = records[key]
            cid = place["canonical_entity_id"]
            place["aliases"] = aliases[cid]
            if not place["google_place_id"]:
                place["google_place_id"] = "mia-" + cid
                place["source_url"] = doc["source_url"]
            place["images"] = place["images"] or []
            place["match_priority"] = priority(
                doc["section_title"], doc["content"], [place["name"], *place["aliases"]]
            )
            places[key].append((place["entity_id"], place))
        for key, doc in records.items():
            unique, linked = {}, defaultdict(list)
            for eid, place in places.pop(key, ()):
                identity = (
                    place["google_place_id"],
                    place["province_id"],
                    place["destination_id"],
                )
                primary = unique.setdefault(identity, place)
                primary["images"] = list(
                    dict.fromkeys(primary["images"] + place["images"])
                )
                linked[eid].append(primary)
            doc["places"] = list(unique.values())
            if doc["source"] == "mia":
                mia_places(
                    doc, linked, photos.get(doc["article_id"], ()), resolved_only=True
                )
        seen += len(records)
        yield records
    if seen != total:
        raise ValueError(f"Indexed {seen} of {total} chunks")


def has_images(item):
    return any(
        isinstance(path, str) and path.strip() for path in item.get("images") or ()
    )


def signature(data):
    return (
        hashlib.sha256(
            json.dumps(data, sort_keys=True, ensure_ascii=False).encode()
        ).digest(),
        hashlib.sha256(data["passage"].encode()).digest(),
        data["embedding"],
    )


def stored(client):
    points = {}
    body = {"limit": 128, "with_payload": True, "with_vector": False}
    while True:
        page = client._request("POST", f"/collections/{NAME}/points/scroll", body)[
            "result"
        ]
        for hit in page["points"]:
            data = hit["payload"]
            if hit["id"] != point_id(NAME, "blog", data["chunk_id"], data["part"]):
                raise ValueError("Unexpected points in Blog collection")
            points[hit["id"]] = signature(data)
        body["offset"] = page["next_page_offset"]
        if body["offset"] is None:
            return points


def index(client, model=None, batch_size=None):
    # Only one publisher per Dagster code container, including direct CLI calls.
    with open(Path(tempfile.gettempdir()) / (NAME + ".lock"), "a") as guard:
        if model is None:
            try:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SystemExit(
                    f"{NAME} is being published. Retry indexes after publication."
                ) from None
            return {
                "collection": NAME,
                "indexes_requested": ensure_payload_indexes(client),
            }
        fcntl.flock(guard, fcntl.LOCK_EX)
        if client.collection(NAME) is None:
            client.create_collection(
                NAME, {"size": model.dimension, "distance": "Cosine"}
            )
        indexes = ensure_payload_indexes(client)
        return {**publish(client, model, batch_size), "indexes_requested": indexes}


def publish(client, model, batch_size):
    db = TrinoDatabase(
        replace(ApiSettings.from_env(), trino_request_timeout_seconds=180)
    )
    pins = snapshots(db)
    fingerprint = model.model_fingerprint + ":" + model.config_fingerprint
    inputs = dict(
        snapshots=pins,
        embedding=fingerprint,
        logic=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
    )
    version = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
    current = stored(client)
    expected = {}
    changes = metadata = chunks = skipped = 0
    for docs in documents(db):
        if snapshots(db) != pins:
            raise ValueError("Blog snapshots changed before publication")
        pending = {}
        operations = []
        for key, doc in docs.items():
            doc["places"] = [p for p in doc["places"] if has_images(p)]
            if not doc["places"] and not any(map(has_images, doc["entities"])):
                skipped += 1
                continue
            chunks += 1
            for part in model.chunks(doc["content"]):
                pid = point_id(NAME, "blog", key, part.index)
                data = dict(
                    doc, part=part.index, passage=part.text, embedding=fingerprint
                )
                mark = signature(data)
                expected[pid] = mark
                previous = current.get(pid)
                if previous == mark:
                    continue
                if previous and previous[1:] == mark[1:]:
                    operations.append(
                        {"overwrite_payload": {"payload": data, "points": [pid]}}
                    )
                else:
                    pending[pid] = (part, data)
        for start in range(0, len(operations), batch_size):
            client._request(
                "POST",
                f"/collections/{NAME}/points/batch?wait=true",
                {"operations": operations[start : start + batch_size]},
            )
        metadata += len(operations)
        ordered = sorted(pending, key=lambda pid: len(pending[pid][0].text))
        print(
            f"{chunks} chunks with images, {skipped} skipped, "
            f"{len(pending)} passages to encode in this batch",
            file=sys.stderr,
            flush=True,
        )
        for start in range(0, len(ordered), batch_size):
            ids = ordered[start : start + batch_size]
            vectors = model.encode([pending[pid][0] for pid in ids])
            upsert_with_retry(
                client,
                NAME,
                [
                    (pid, vec, pending[pid][1])
                    for pid, vec in zip(ids, vectors, strict=True)
                ],
                batch_size=batch_size,
            )
            changes += len(ids)
            print(f"Upserted {changes} passages", file=sys.stderr, flush=True)
    if not expected:
        raise ValueError("No passages to index")
    if snapshots(db) != pins:
        raise ValueError("Inputs changed during index build. Retry publication.")
    stale = current.keys() - expected.keys()
    if stale:
        client._request(
            "POST",
            f"/collections/{NAME}/points/delete?wait=true",
            {"points": sorted(stale)},
        )
    actual = stored(client) if changes or metadata or stale else current
    if actual != expected:
        raise RuntimeError("Qdrant contents differ from Blog inputs")
    updated = changes + metadata + len(stale)
    return dict(
        input_version=version,
        input_pins=inputs,
        rows=len(actual),
        row_counts={NAME: len(actual)},
        rows_updated=updated,
        status="written" if updated else "skipped",
        metadata_updated=metadata,
        collection=NAME,
        chunks=chunks,
        skipped_without_images=skipped,
        points=len(actual),
        upserted=changes,
        removed=len(stale),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("index")
    commands.add_parser("indexes", help="Add missing payload indexes without embedding")
    lookup = commands.add_parser("search")
    lookup.add_argument("query")
    lookup.add_argument("--province", help="province_id, e.g. lam-dong")
    lookup.add_argument("--destination", type=int, help="destination_id")
    lookup.add_argument("--entity-type", type=str.upper)
    lookup.add_argument("--limit", type=int, default=5)
    args = parser.parse_args()
    if args.command == "search" and not 1 <= args.limit <= 100:
        parser.error("--limit must be between 1 and 100")
    if args.command == "indexes":
        config, _, _ = load_provisioning_configs()
        print(json.dumps(index(blog_client(config))))
        return
    client, model, batch = connect()
    if args.command == "index":
        result = index(client, model, batch)
    else:
        result = search(
            client,
            model,
            args.query,
            args.limit,
            args.province,
            args.destination,
            args.entity_type,
        )
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
