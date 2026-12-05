"""Loss-checked V4 to V5 projection; source rows and accepted recipes stay intact."""

from travel_intelligence.gold.conformed_services import rows_fingerprint, unique
from travel_intelligence.gold.conformed_simple_contracts import (
    ASPECT_FACT,
    ASPECT_FIELDS,
    ASPECT_IDENTITY,
    BUSINESS_GRAINS,
    CALENDARS,
    KEYS,
    OMITTED,
    REFERENCES,
    RENAMED,
    TABLES,
    VERSION,
    definitions,
)
from travel_intelligence.gold.conformed_slim import (
    CHANGED_METADATA,
    consistent_context,
    key,
    validate_slim,
)
from travel_intelligence.gold.conformed_slim_contracts import (
    PLACE_FACTS,
    PLACE_FIELDS,
    PLACE_IDENTITY,
    VIDEO_BRIDGE,
    VIDEO_FACTS,
    VIDEO_FIELDS,
    VIDEO_IDENTITY,
)


def validate_simple(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Unexpected V5 tables")
    for table in TABLES:
        name = table.name
        fields = definitions(table)
        unique(tables[name], KEYS[name], name)
        for row in tables[name]:
            if set(row) != set(fields):
                raise ValueError("V5 fields differ: " + name)
            if name not in CALENDARS and (
                row["release_id"] != release or row["contract_version"] != VERSION
            ):
                raise ValueError("Mixed V5 release/version")
            if any(row[c] is None for c, ddl in fields.items() if "NOT NULL" in ddl):
                raise ValueError("Missing required V5 value: " + name)
    for child, local, parent, remote in REFERENCES:
        targets = {row[remote] for row in tables[parent]}
        if any(r[local] is not None and r[local] not in targets for r in tables[child]):
            raise ValueError(f"Orphan V5 FK: {child}.{local}")
    for name, grain in BUSINESS_GRAINS.items():
        unique(tables[name], grain, name + " business grain")
    consistent_context(
        tables[ASPECT_FACT], ASPECT_IDENTITY, ASPECT_FIELDS, "review aspect"
    )
    consistent_context(
        [r for n in PLACE_FACTS for r in tables[n]],
        PLACE_IDENTITY,
        tuple(PLACE_FIELDS.values()),
        "source place",
    )
    consistent_context(
        [r for n in VIDEO_FACTS for r in tables[n]],
        VIDEO_IDENTITY,
        tuple(VIDEO_FIELDS.values()),
        "video",
    )
    unique(
        tables[VIDEO_BRIDGE], (*VIDEO_IDENTITY, "source_keyword_id"), "video membership"
    )
    observed = {key(r, VIDEO_IDENTITY) for r in tables["fact_video_observation"]}
    for name in (VIDEO_BRIDGE, "fact_comment_occurrence"):
        if any(key(r, VIDEO_IDENTITY) not in observed for r in tables[name]):
            raise ValueError("Unknown native video identity: " + name)
    places = {key(r, PLACE_IDENTITY) for r in tables["fact_place_observation"]}
    if any(
        key(r, PLACE_IDENTITY) not in places
        for r in tables["fact_review_corpus_snapshot"]
    ):
        raise ValueError("Review corpus has no source-place observation")
    corpus_key = (*PLACE_IDENTITY, "corpus_id")
    corpus = {key(r, corpus_key) for r in tables["fact_review_corpus_snapshot"]}
    if any(key(r, corpus_key) not in corpus for r in tables[ASPECT_FACT]):
        raise ValueError("Aspect does not belong to a known source-place corpus")


def project_simple(
    parent, *, parent_release, release, run_id, built_at, config_fingerprint
):
    validate_slim(parent, parent_release)
    aspects = {r["aspect_sk"]: r for r in parent["dim_aspect"]}
    used = set()
    result = {}
    for original_name, originals in parent.items():
        if original_name in OMITTED:
            continue
        name = RENAMED.get(original_name, original_name)
        rows = []
        for original in originals:
            row = dict(original)
            if name == ASPECT_FACT:
                old_aspect = row.pop("aspect_sk")
                used.add(old_aspect)
                row.update({c: aspects[old_aspect][c] for c in ASPECT_FIELDS})
            if name not in CALENDARS:
                row.update(
                    release_id=release,
                    contract_version=VERSION,
                    gold_run_id=run_id,
                    built_at=built_at,
                    config_fingerprint=config_fingerprint,
                )
            removed = {"aspect_sk"} if name == ASPECT_FACT else set()
            for c in (
                set(original)
                - removed
                - (CHANGED_METADATA if name not in CALENDARS else set())
            ):
                if row[c] != original[c]:
                    raise ValueError(f"V5 changed retained value: {name}.{c}")
            rows.append(row)
        result[name] = rows
    if used != set(aspects):
        raise ValueError("Omitted aspect dimension has unrepresented members")
    validate_simple(result, release)
    return result, {
        "release_id": release,
        "model_version": VERSION,
        "table_counts": {n: len(rows) for n, rows in result.items()},
        "table_content_fingerprints": {
            n: rows_fingerprint(rows) for n, rows in result.items()
        },
        "inline_projection": {
            "omitted_tables": sorted(OMITTED),
            "renamed_tables": RENAMED,
            "inline_aspect_fields": ASPECT_FIELDS,
            "represented_aspects": len(used),
            "retained_values_changed": False,
            "nulls_preserved": True,
            "retained_row_counts_unchanged": all(
                len(result[RENAMED.get(n, n)]) == len(rows)
                for n, rows in parent.items()
                if n not in OMITTED
            ),
            "physical_fk_count": len(REFERENCES),
            "native_reference_checks": 4,
        },
    }
