"""Build the chunk to Maps bridge from committed Silver snapshots."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]
from scripts.silver.load_googlemap import digest, file_versions, run, snapshot_ids  # noqa: E402
from travel_intelligence.gold import blog_search  # noqa: E402


def load(spark, args):
    from pyspark.sql import functions as F

    from scripts.silver.commit_weather import table_write_lock
    from scripts.silver.load_places import current_snapshot, different

    target = "travel.gold_v2.blog_chunk_attractions"
    ddl = ROOT / "infra/spark/sql/gold_blog_search.sql"
    files = [
        Path(__file__),
        ddl,
        Path(blog_search.__file__),
        ROOT / "scripts/silver/load_googlemap.py",
    ]
    sources = [
        "travel.silver_v2." + name
        for name in (
            "blog_articles_chunk",
            "blog_article_destinations",
            "blog_chunk_entities",
            "entity_registry",
            "googlemap_attractions",
            "mia_articles_chunk",
        )
    ]
    with table_write_lock(spark, target):
        ids = snapshot_ids(spark, sources)
        inputs = dict(snapshots=ids, logic=file_versions(files))
        version = digest(inputs)
        chunks, contexts, mentions, registry, places, mia = (
            spark.read.option("snapshot-id", ids[t]).table(t) for t in sources
        )
        fields = ["chunk_id", "article_id", "section_title", "content"]
        geo = ["article_id", "province_id", "destination_id"]
        rows = blog_search.links(
            chunks.select(*fields)
            .unionByName(mia.select(*fields))
            .repartition(12)
            .toLocalIterator(),
            contexts.select(*geo)
            .unionByName(mia.select(*geo).distinct())
            .toLocalIterator(),
            mentions.where("entity_type='ATTRACTION'")
            .select("chunk_id", "entity_type", "entity_text")
            .toLocalIterator(),
            registry.where("entity_type='ATTRACTION'").toLocalIterator(),
            places.toLocalIterator(),
        )
        if not rows:
            raise ValueError("No matching blog attractions, check NER and alias export")
        spark.sql(ddl.read_text().strip().rstrip(";"))
        expected = spark.createDataFrame(rows, spark.table(target).schema)
        changed = different(expected, spark.table(target))
        if (
            ids != snapshot_ids(spark, sources)
            or file_versions(files) != inputs["logic"]
        ):
            raise ValueError("Blog inputs changed before commit")
        if changed:
            expected.coalesce(1).writeTo(target).option(
                "snapshot-property.blog.version", version
            ).overwrite(F.lit(True))
            spark.catalog.refreshTable(target)
            if different(expected, spark.table(target)):
                raise ValueError("Gold mapping verification failed")
        return dict(
            input_version=version,
            input_pins=inputs,
            snapshot_id=current_snapshot(spark, target),
            rows=len(rows),
            row_counts={target: len(rows)},
            rows_updated=len(rows) if changed else 0,
            status="written" if changed else "skipped",
        )


if __name__ == "__main__":
    run(load)
