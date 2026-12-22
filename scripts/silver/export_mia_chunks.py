"""Export a single committed MIA snapshot for external NER annotation."""

import argparse
import json
import sys
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile

import trino.dbapi

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from travel_intelligence.api.config import ApiSettings  # noqa: E402

DEFAULT = ROOT / "data/ner/raw/mia_articles_chunk_all.jsonl"


def export(cursor, output):
    cursor.execute("""SELECT snapshot_id FROM travel.silver_v2."mia_articles_chunk$refs"
        WHERE name='main'""")
    snapshot = int(cursor.fetchone()[0])
    table = f"travel.silver_v2.mia_articles_chunk FOR VERSION AS OF {snapshot}"
    cursor.execute(f"SELECT count(*), count(DISTINCT chunk_id) FROM {table}")
    total, distinct = cursor.fetchone()
    if not total or total != distinct:
        raise ValueError("Missing or duplicate MIA chunk IDs")
    cursor.execute(f"""SELECT chunk_id,article_id,chunk_index,section_index,title,
        section_title,content,province_id,destination_id,source_url
        FROM {table} ORDER BY article_id,chunk_index""")
    fields = [col[0] for col in cursor.description]
    output.parent.mkdir(parents=True, exist_ok=True)
    stream = NamedTemporaryFile("w", dir=output.parent, encoding="utf-8", delete=False)
    temporary = Path(stream.name)
    try:
        count = 0
        with stream:
            for row in cursor:
                item = dict(zip(fields, row, strict=True))
                if not item["content"].strip():
                    raise ValueError(f"Empty content for {item['chunk_id']}")
                stream.write(json.dumps(item, ensure_ascii=False) + "\n")
                count += 1
        if count != total:
            raise ValueError("Incomplete MIA export")
        temporary.replace(output)
        print(f"Exported {count} chunks from snapshot {snapshot} to {output}")
    finally:
        temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT)
    args = parser.parse_args()
    settings = ApiSettings.from_env()
    with (
        closing(
            trino.dbapi.connect(
                host=settings.trino_host,
                port=settings.trino_port,
                user=settings.trino_user,
                http_scheme=settings.trino_http_scheme,
                request_timeout=settings.trino_request_timeout_seconds,
            )
        ) as db,
        closing(db.cursor()) as cursor,
    ):
        export(cursor, args.output)
