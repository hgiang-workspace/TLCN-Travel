"""Materialize one pinned Maps export using the existing Spark driver."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]


def inventory(root):
    root = root.resolve()
    from PIL import Image

    images = (root / "images").resolve(strict=True)
    valid = {}
    for path in sorted(images.rglob("*")):
        if path.suffix.lower() not in {
            ".jpg",
            ".jpeg",
            ".png",
        } or not path.resolve().is_relative_to(images):
            continue
        try:
            with Image.open(path) as image:
                image.verify()
            valid[path.relative_to(root).as_posix()] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
        except (ValueError, OSError, SyntaxError):
            continue
    return valid


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def file_versions(paths):
    return {
        str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in paths
    }


def snapshot_ids(spark, tables):
    from scripts.silver.load_places import current_snapshot

    result = {}
    for name in tables:
        if not spark.catalog.tableExists(name):
            raise ValueError(f"Materialize {name} first")
        spark.catalog.refreshTable(name)
        result[name] = current_snapshot(spark, name)
    return result


def load(spark, args):
    from scripts.silver.commit_weather import table_write_lock
    from scripts.silver.load_places import write_table
    from travel_intelligence.ingestion.bronze_read import (
        BronzeObjectPin,
        BronzeSnapshotReader,
        pin_bronze_objects,
    )
    from travel_intelligence.ingestion.osm import object_store
    from travel_intelligence.silver import googlemap

    store = object_store()
    pins = tuple(BronzeObjectPin(**item) for item in json.loads(args.pins))
    keys = [pin.manifest_key for pin in pins]
    if len(keys) != 1 or not keys[0].startswith("bronze/_manifests/googlemap/"):
        raise ValueError("Expected one pinned Google Maps snapshot")
    manifest = json.loads(store.get(keys[0]))
    if (
        manifest["record_type"] != "attraction_observation"
        or datetime.fromisoformat(manifest["ingested_at"]) > args.as_of
    ):
        raise ValueError("Invalid Maps snapshot or cutoff")
    records = BronzeSnapshotReader(store, allowed_sources=("googlemap",)).records(pins)
    geo = ROOT / "artifacts/geography"
    ddl = ROOT / "infra/spark/sql/silver_googlemap.sql"
    files = [
        Path(__file__),
        Path(googlemap.__file__),
        ddl,
        geo / "vietnam-adm1-hdx-2020.geojson",
        geo / "vietnam-adm1-hdx-2020-crosswalk.csv",
    ]
    target = "travel.silver_v2.googlemap_attractions"
    with table_write_lock(spark, target):
        snapshots = snapshot_ids(
            spark, ["travel.gold_v2.province", "travel.gold_v2.destination"]
        )
        provinces = {
            r.province_id
            for r in spark.table("travel.gold_v2.province")
            .where("valid_to is null")
            .collect()
        }
        destinations = {
            r.destination_id: r.province_id
            for r in spark.table("travel.gold_v2.destination").collect()
            if r.province_id in provinces
        }

        def images():
            return json.loads(
                subprocess.check_output(
                    [
                        os.environ.get("PYSPARK_PYTHON", sys.executable),
                        __file__,
                        "--images",
                    ]
                )
            )

        valid = images()
        inputs = dict(
            bronze=[asdict(p) for p in pins],
            snapshots=snapshots,
            logic=file_versions(files),
            images=digest(valid),
        )
        version = digest(inputs)
        rows, quality = googlemap.normalize(
            records, googlemap.polygons(geo), destinations, valid
        )
        ingested = json.loads(store.get(keys[0]))["ingested_at"]
        if spark.catalog.tableExists(target):
            prior = spark.sql(
                f"SELECT summary FROM {target}.snapshots WHERE snapshot_id IN "
                f"(SELECT snapshot_id FROM {target}.refs WHERE name='main')"
            ).first()
            if (
                prior
                and prior.summary.get("maps.ingested")
                and datetime.fromisoformat(prior.summary["maps.ingested"])
                > datetime.fromisoformat(ingested)
            ):
                raise ValueError("Refusing stale Maps export")
        if (
            snapshot_ids(spark, snapshots) != snapshots
            or pin_bronze_objects(store, keys) != pins
            or images() != valid
            or file_versions(files) != inputs["logic"]
        ):
            raise ValueError("Inputs changed during Maps build")
        report = write_table(
            spark,
            "googlemap_attractions",
            rows,
            True,
            ddl_path=ddl,
            snapshot_properties={"maps.version": version, "maps.ingested": ingested},
        )
        return dict(
            **report,
            input_version=version,
            input_pins=inputs,
            quality=quality,
            row_counts={target: len(rows)},
        )


REVIEWS = "googlemap_reviews"
ASPECTS = "googlemap_review_aspects"


def prediction(item):
    label, score = item["sentiment"], item["sentiment_score"]
    if label not in {"positive", "negative", "neutral"} or not 0 <= score <= 1:
        raise ValueError("Invalid Google Maps sentiment")
    return dict(sentiment=label, sentiment_score=float(score))


def sentiment_rows(payload, links):
    reviews, aspects = {}, {}
    quality = dict(total=0, unmatched=0, duplicates=0, empty=0)
    for line in payload.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        quality["total"] += 1
        match = re.search(r"!1s(0x[0-9a-f]+:0x[0-9a-f]+)", item["source_url"])
        if item["source"] != "google_maps" or not match:
            raise ValueError("Invalid Google Maps review source")
        place = match[1]
        province = item["province_id"]
        if not any(
            c["province_id"] == province
            and (place, item["entity_id"], province, int(c["destination_id"])) in links
            for c in item["contexts"]
        ):
            quality["unmatched"] += 1
            continue
        text = item["text"] or ""
        rating, when = item["rating"], item["time_text"]
        if rating is not None and rating not in range(1, 6):
            raise ValueError("Invalid review rating")
        # Match the UI identity across entities without using a mutable review index.
        rid = digest([place, " ".join(text.split()).casefold(), rating, when])
        if rid in reviews:
            quality["duplicates"] += 1
            continue
        if text.strip():
            if item["sentiment_status"] != "predicted":
                raise ValueError("Missing prediction for a nonempty review")
            result = prediction(item)
        else:
            quality["empty"] += 1
            result = dict(sentiment=None, sentiment_score=None)
        reviews[rid] = dict(
            review_id=rid,
            google_place_id=place,
            rating=rating,
            review_text=text if text.strip() else None,
            time_text=when,
            **result,
        )
        for a in item["aspects"]:
            start, end = a["start"], a["end"]
            if not 0 <= start < end <= len(text) or text[start:end] != a["text"]:
                raise ValueError(f"Invalid aspect span in review {rid}")
            key = (rid, a["aspect"], start, end)
            aspects[key] = dict(
                review_id=rid,
                aspect=a["aspect"],
                aspect_text=a["text"],
                start_offset=start,
                end_offset=end,
                keywords=a["keywords"],
                **prediction(a),
            )
    if not reviews:
        raise ValueError(
            "No matching reviews. Check the sentiment export and googlemap_attractions"
        )
    return list(reviews.values()), list(aspects.values()), quality


def load_sentiment(spark, args):
    from scripts.silver.commit_weather import table_write_lock
    from scripts.silver.load_places import write_table

    name = args.sentiment_table
    source = Path("/opt/dagster/ggmap-ivivu/attractions_aspects.jsonl")
    ddl = ROOT / "infra/spark/sql/silver_googlemap.sql"
    maps = "travel.silver_v2.googlemap_attractions"
    parent = "travel.silver_v2." + REVIEWS
    tables = [maps, parent] if name == ASPECTS else [maps]
    files = [Path(__file__), ddl]
    with table_write_lock(spark, maps):
        payload = source.read_bytes()
        inputs = dict(
            export=hashlib.sha256(payload).hexdigest(),
            snapshots=snapshot_ids(spark, tables),
            logic=file_versions(files),
        )
        version = digest(inputs)
        links = set(
            spark.table(maps)
            .select("google_place_id", "entity_id", "province_id", "destination_id")
            .collect()
        )
        reviews, aspects, quality = sentiment_rows(payload, links)
        if name == ASPECTS:
            actual = {r.review_id: r.asDict() for r in spark.table(parent).collect()}
            if actual != {r["review_id"]: r for r in reviews}:
                raise ValueError("Materialize googlemap_reviews with this export first")
        rows = aspects if name == ASPECTS else reviews
        if (
            source.read_bytes() != payload
            or snapshot_ids(spark, tables) != inputs["snapshots"]
            or file_versions(files) != inputs["logic"]
        ):
            raise ValueError("Google Maps sentiment inputs changed during build")
        report = write_table(
            spark,
            name,
            rows,
            True,
            ddl_path=ddl,
            snapshot_properties={"maps.sentiment.version": version},
        )
        return dict(
            **report,
            input_version=version,
            input_pins=inputs,
            quality=quality,
            row_counts={name: len(rows)},
        )


def run(loader, bronze=False):
    parser = argparse.ArgumentParser()
    if bronze:
        mode = parser.add_mutually_exclusive_group(required=True)
        mode.add_argument("--pins")
        mode.add_argument("--sentiment-table", choices=[REVIEWS, ASPECTS])
    parser.add_argument("--as-of", type=datetime.fromisoformat, required=True)
    parser.add_argument("--execute-writes", action="store_true", required=True)
    args = parser.parse_args()
    if bronze and args.sentiment_table:
        loader = load_sentiment
    if args.as_of.utcoffset() is None:
        parser.error("Timezone required")
    from scripts.smoke.spark_iceberg_smoke import build_spark

    os.environ.update(
        SPARK_DRIVER_PORT="0",
        SPARK_BLOCK_MANAGER_PORT="0",
        SPARK_APPLICATION_CORES="1",
        SPARK_EXECUTOR_CORES="1",
        SPARK_EXECUTOR_MEMORY="768m",
    )
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        print(json.dumps(loader(spark, args), sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    if sys.argv[1:] == ["--images"]:
        print(
            json.dumps(
                inventory(
                    Path(os.environ.get("GOOGLEMAP_ROOT", ROOT / "data/raw/googlemap"))
                )
            )
        )
    else:
        run(load, True)
