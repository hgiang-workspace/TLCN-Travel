"""Resolve blog attraction aliases from pinned Silver and Gold snapshots."""

import sys
from collections import Counter, defaultdict
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]
from scripts.silver.load_googlemap import digest, file_versions, run, snapshot_ids  # noqa: E402
from travel_intelligence.gold import blog_entity_resolution, blog_search  # noqa: E402


def load(spark, args):
    from pyspark.sql import functions as F

    from scripts.silver.commit_weather import table_write_lock
    from scripts.silver.load_places import current_snapshot, different

    target = "travel.gold_v2.blog_entity_mapping"
    ddl = ROOT / "infra/spark/sql/gold_blog_entity_mapping.sql"
    config = ROOT / "configs/matching/blog_entity_resolution.yaml"
    files = [
        config,
        Path(blog_entity_resolution.__file__),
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
    sources.append("travel.gold_v2.blog_chunk_attractions")
    with table_write_lock(spark, target):
        ids = snapshot_ids(spark, sources)
        inputs = dict(snapshots=ids, logic=file_versions(files))
        version = digest(inputs)
        if spark.catalog.tableExists(target):
            spark.catalog.refreshTable(target)
            prior = spark.sql(f"""
                SELECT s.snapshot_id, s.summary['blog.version'] AS version,
                       s.summary['total-records'] AS records
                FROM {target}.snapshots s JOIN {target}.refs r
                  ON r.snapshot_id=s.snapshot_id WHERE r.name='main'
            """).first()
            if prior and prior.version == version and prior.records:
                count = int(prior.records)
                return dict(
                    input_version=version,
                    input_pins=inputs,
                    snapshot_id=prior.snapshot_id,
                    rows=count,
                    row_counts={target: count},
                    rows_updated=0,
                    status="skipped",
                )
        chunks, contexts, mentions, registry, places, mia, bridge = (
            spark.read.option("snapshot-id", ids[t]).table(t) for t in sources
        )
        resolver = blog_entity_resolution.Resolver(yaml.safe_load(config.read_text()))
        geo = defaultdict(set)
        for c in contexts.select(
            "article_id", "province_id", "destination_id"
        ).toLocalIterator():
            if c.province_id and c.destination_id is not None:
                geo[c.article_id].add((c.province_id, c.destination_id))
        by_name = {
            r.normalized_name: r.entity_id
            for r in registry.where("entity_type='ATTRACTION'").toLocalIterator()
        }
        displays = {}
        for g in places.select(
            "province_id", "destination_id", "google_place_id", "name"
        ).toLocalIterator():
            k = g.province_id, g.destination_id, g.google_place_id
            displays[k] = max(displays.get(k, ""), g.name or "")
        direct = defaultdict(dict)
        for b in bridge.toLocalIterator():
            scope = b.province_id, b.destination_id
            direct[b.chunk_id, b.entity_id, scope][b.google_place_id] = displays[
                *scope, b.google_place_id
            ]
        by_chunk = defaultdict(list)
        for m in (
            mentions.where("entity_type='ATTRACTION'")
            .select("chunk_id", "entity_text", "source", "start_offset", "end_offset")
            .toLocalIterator()
        ):
            by_chunk[m.chunk_id].append(m)
        fields = ["chunk_id", "article_id", "section_title", "content"]
        for frame, local in [
            (chunks.select(*fields), False),
            (mia.select(*fields, "province_id", "destination_id"), True),
        ]:
            for c in frame.repartition(12).toLocalIterator():
                scopes = (
                    [(c.province_id, c.destination_id)] if local else geo[c.article_id]
                )
                for m in by_chunk.pop(c.chunk_id, ()):
                    name = m.entity_text
                    eid = by_name[blog_search.normalized(name)]
                    text = (
                        c[m.source]
                        if m.source in ("section_title", "content")
                        else None
                    )
                    candidate = resolver.recover(
                        text, name, m.start_offset, m.end_offset
                    )
                    for scope in scopes:
                        links = direct.get((c.chunk_id, eid, scope), {})
                        if len(scopes) > 1 and not links:
                            continue
                        resolver.add(
                            scope,
                            c.chunk_id,
                            eid,
                            c.article_id,
                            name,
                            candidate,
                            c.section_title,
                            links,
                        )
        if by_chunk:
            raise ValueError("Missing article chunks for NER mentions")
        rows = list(resolver.rows())
        del resolver
        stats = dict(
            methods=dict(Counter(r[-1] for r in rows)),
            before=len({(r[1], r[5], r[6]) for r in rows}),
            resolved=len({r[2] for r in rows if r[8]}),
        )
        if not rows:
            raise ValueError("No matching blog attractions, check NER and alias export")
        spark.sql(ddl.read_text().strip().rstrip(";"))
        expected = spark.createDataFrame(
            spark.sparkContext.parallelize(rows, 32), spark.table(target).schema
        )
        changed = different(expected, spark.table(target))
        if (
            ids != snapshot_ids(spark, sources)
            or file_versions(files) != inputs["logic"]
        ):
            raise ValueError("Blog inputs changed before commit")
        if changed:
            expected.repartition(1).writeTo(target).option(
                "snapshot-property.blog.version", version
            ).overwrite(F.lit(True))
            spark.catalog.refreshTable(target)
            if different(expected, spark.table(target)):
                raise ValueError("Gold mapping verification failed")
        return dict(
            resolution=stats,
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
