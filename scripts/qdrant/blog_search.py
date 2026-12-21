"""Index Blog Silver in Qdrant and retrieve Vietnamese passages without an LLM."""

import argparse
import fcntl
import hashlib
import json
import sys
import tempfile
import unicodedata
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from travel_intelligence.api.config import ApiSettings  # noqa: E402
from travel_intelligence.api.database import TrinoDatabase  # noqa: E402
from travel_intelligence.qdrant.blog import NAME, connect, search  # noqa: E402
from travel_intelligence.qdrant.indexing import point_id, upsert_with_retry  # noqa: E402


def snapshots(db):
    tables = (
        "silver_v2.blog_articles_chunk",
        "silver_v2.blog_article_destinations",
        "silver_v2.blog_chunk_entities",
        "silver_v2.entity_registry",
        "silver_v2.googlemap_attractions",
        "gold_v2.blog_chunk_attractions",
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


def documents(db):
    records = {}
    for row in db.fetch_all("""
        SELECT c.chunk_id, c.article_id, c.title, c.section_title, c.content,
               c.source, c.source_url, m.province_id, p.name AS province_name,
               m.destination_id, d.name AS destination_name
        FROM travel.silver_v2.blog_articles_chunk c
        LEFT JOIN travel.silver_v2.blog_article_destinations m
          ON m.article_id=c.article_id
        LEFT JOIN travel.gold_v2.destination d
          ON d.destination_id=m.destination_id AND d.province_id=m.province_id
        LEFT JOIN travel.gold_v2.province p
          ON p.province_id=m.province_id AND p.valid_to IS NULL
        ORDER BY c.chunk_id, m.destination_id
    """):
        geo = {
            k: row.pop(k)
            for k in (
                "province_id",
                "province_name",
                "destination_id",
                "destination_name",
            )
        }
        doc = records.setdefault(
            row["chunk_id"], dict(row, contexts=[], entities=[], places=[])
        )
        if geo["destination_id"] is not None:
            if not geo["province_name"] or not geo["destination_name"]:
                raise ValueError(f"Unresolved geographic context: {geo}")
            if geo not in doc["contexts"]:
                doc["contexts"].append(geo)

    registry = {
        (r["entity_type"], r["normalized_name"]): r["entity_id"]
        for r in db.fetch_all("""
            SELECT entity_type, normalized_name, entity_id
            FROM travel.silver_v2.entity_registry
        """)
    }
    mentions = db.fetch_all("""
        SELECT chunk_id, entity_type, entity_text
        FROM travel.silver_v2.blog_chunk_entities
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
    """)
    if not records or not mentions or not registry:
        raise ValueError("Materialize Blog and NER before indexing")
    for row in mentions:
        doc = records[row.pop("chunk_id")]
        name = " ".join(unicodedata.normalize("NFC", row["entity_text"]).split())
        identity = registry[row["entity_type"], name.casefold()]
        if not any(e["entity_id"] == identity for e in doc["entities"]):
            doc["entities"].append(dict(row, entity_id=identity))
    places = db.fetch_all("""
        SELECT DISTINCT b.chunk_id,b.google_place_id,b.province_id,b.destination_id,
               b.match_priority,g.name,g.address,g.latitude,g.longitude,g.rating,
               g.images,g.source_url
        FROM travel.gold_v2.blog_chunk_attractions b
        JOIN travel.silver_v2.googlemap_attractions g
          ON b.google_place_id=g.google_place_id AND b.province_id=g.province_id
          AND b.destination_id=g.destination_id
          AND contains(g.source_entity_ids,b.entity_id)
        ORDER BY b.chunk_id,b.match_priority,b.google_place_id,
            b.province_id,b.destination_id,g.source_url
    """)
    if not places:
        raise ValueError("No links to Maps. Materialize blog_chunk_attractions first")
    for place in places:
        doc = records[place.pop("chunk_id")]
        key = ("google_place_id", "province_id", "destination_id")
        if not any(all(p[k] == place[k] for k in key) for p in doc["places"]):
            doc["places"].append(place)
    return records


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
            points[hit["id"]] = data
        body["offset"] = page["next_page_offset"]
        if body["offset"] is None:
            return points


def index(client, model, batch_size):
    # Only one publisher per Dagster code container, including direct CLI calls.
    with open(Path(tempfile.gettempdir()) / (NAME + ".lock"), "a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        return publish(client, model, batch_size)


def publish(client, model, batch_size):
    db = TrinoDatabase(ApiSettings.from_env())
    pins = snapshots(db)
    docs = documents(db)
    fingerprint = model.model_fingerprint + ":" + model.config_fingerprint
    inputs = dict(
        snapshots=pins,
        embedding=fingerprint,
        logic=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
    )
    version = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
    expected = {}
    for key, doc in docs.items():
        for part in model.chunks(doc["content"]):
            pid = point_id(NAME, "blog", key, part.index)
            expected[pid] = (
                part,
                dict(doc, part=part.index, passage=part.text, embedding=fingerprint),
            )
    if not expected:
        raise ValueError("No passages to index")
    if client.collection(NAME) is None:
        client.create_collection(NAME, {"size": model.dimension, "distance": "Cosine"})
    current = stored(client)
    if snapshots(db) != pins:
        raise ValueError("Blog snapshots changed before publication")
    changes, metadata = [], []
    for pid, (_, data) in expected.items():
        previous = current.get(pid, {})
        if previous == data:
            continue
        if (
            previous.get("passage") == data["passage"]
            and previous.get("embedding") == fingerprint
        ):
            metadata.append(pid)
        else:
            changes.append(pid)
    for start in range(0, len(metadata), batch_size):
        operations = [
            {"overwrite_payload": {"payload": expected[pid][1], "points": [pid]}}
            for pid in metadata[start : start + batch_size]
        ]
        client._request(
            "POST",
            f"/collections/{NAME}/points/batch?wait=true",
            {"operations": operations},
        )
    print(
        f"{len(docs)} chunks, {len(expected)} points, {len(changes)} to upsert",
        file=sys.stderr,
        flush=True,
    )
    for start in range(0, len(changes), batch_size):
        ids = changes[start : start + batch_size]
        vectors = model.encode([expected[pid][0] for pid in ids])
        upsert_with_retry(
            client,
            NAME,
            [
                (pid, vec, expected[pid][1])
                for pid, vec in zip(ids, vectors, strict=True)
            ],
            batch_size=batch_size,
        )
        print(f"{start + len(ids)}/{len(changes)}", file=sys.stderr, flush=True)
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
    if actual.keys() != expected.keys() or any(
        data != expected[pid][1] for pid, data in actual.items()
    ):
        raise RuntimeError("Qdrant contents differ from Blog inputs")
    updated = len(changes) + len(metadata) + len(stale)
    return dict(
        input_version=version,
        input_pins=inputs,
        rows=len(actual),
        row_counts={NAME: len(actual)},
        rows_updated=updated,
        status="written" if updated else "skipped",
        metadata_updated=len(metadata),
        collection=NAME,
        chunks=len(docs),
        points=len(actual),
        upserted=len(changes),
        removed=len(stale),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("index")
    lookup = commands.add_parser("search")
    lookup.add_argument("query")
    lookup.add_argument("--province", help="province_id, e.g. lam-dong")
    lookup.add_argument("--destination", type=int, help="destination_id")
    lookup.add_argument("--entity-type", type=str.upper)
    lookup.add_argument("--limit", type=int, default=5)
    args = parser.parse_args()
    if args.command == "search" and not 1 <= args.limit <= 100:
        parser.error("--limit must be between 1 and 100")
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
