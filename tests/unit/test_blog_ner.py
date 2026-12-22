import json

import pytest

from travel_intelligence.silver.blog_ner import (
    mia_batches,
    mia_signature,
    registry,
    validate,
)

CHUNKS = {"c": {"content": "leo núi, leo núi", "section_title": "Núi Cấm"}}
ITEM = dict(
    entity_text="leo núi",
    entity_type="ACTIVITY",
    source="content",
    start_offset=0,
    end_offset=7,
)


def line(entities, label="annotation"):
    return json.dumps(dict(chunk_id="c", entities=entities, label_source=label))


def test_mia_heading_duplicate_and_stale_chunk():
    heading = dict(ITEM, source="heading", entity_text="Núi Cấm", confidence=0.9)
    record = dict(
        CHUNKS["c"],
        article_id="a",
        chunk_id="c",
        entities=[heading, dict(heading, confidence=0.5)],
    )
    signatures = {"c": mia_signature(record)}
    batches = list(mia_batches([json.dumps(record)], signatures, set()))
    assert batches == [
        [
            dict(
                heading,
                source="section_title",
                chunk_id="c",
                label_source="inference",
                model_version=None,
            )
        ]
    ]
    record["content"] = "changed"
    with pytest.raises(ValueError, match="Stale"):
        list(mia_batches([json.dumps(record)], signatures, set()))


def test_fields_offsets_and_empty():
    title = dict(
        ITEM,
        entity_text="Núi Cấm",
        entity_type="ATTRACTION",
        source="section_title",
        confidence=1,
    )
    second = dict(ITEM, start_offset=9, end_offset=16)
    rows, empty = validate([line([ITEM, second, title])], CHUNKS)
    assert not empty and len(rows) == 3
    assert [r["start_offset"] for r in rows] == [0, 9, 0]
    assert rows[0]["confidence"] is None
    assert rows[2]["confidence"] == 1.0
    assert len(registry(rows)) == 2
    assert validate([line([])], CHUNKS) == ([], ["c"])


@pytest.mark.parametrize(
    "change",
    [
        {"start_offset": -1},
        {"end_offset": 8},
        {"start_offset": False},
        {"source": "title"},
        {"entity_text": "sai"},
        {"confidence": 1.1},
    ],
)
def test_invalid_mentions(change):
    with pytest.raises(ValueError, match="line 1"):
        validate([line([{**ITEM, **change}])], CHUNKS)


def test_complete_input_and_annotation_protection():
    for lines in [
        [],
        [line(None)],
        [line([])] * 2,
        [line([], "unknown")],
        [line([], "inference")],
        ['{"chunk_id":"other"}'],
    ]:
        with pytest.raises(ValueError):
            validate(lines, CHUNKS, {"c"})


def test_registry_stable_names_links_and_types():
    rows = [
        ITEM,
        ITEM,
        dict(ITEM, entity_text=" LEO   NÚI "),
        dict(ITEM, entity_type="SERVICE"),
    ]
    first, other = registry(rows)
    assert first["entity_name"] == "leo núi"
    assert first["entity_id"] != other["entity_id"]
    first.update(province_id="p", destination_id=1, place_id="x")
    assert registry(rows, [first]) == [first, other]
    assert registry([], [first, other]) == [first]


def test_dagster_defaults(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.blog_assets import SILVER_KEYS
    from orchestration.dagster.blog_ner_assets import NER_KEYS
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.mia_assets import SILVER_KEYS as MIA_KEYS
    from orchestration.dagster.resources import ObservationResource

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: tuple(("silver_v2", name) for name in NER_KEYS),
    )
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    job = loaded.resolve_job_def("load_blog_ner_silver")
    dg.validate_run_config(job, {})
    assert job.asset_layer.executable_asset_keys == set(NER_KEYS.values())
    graph = loaded.resolve_asset_graph()
    mentions = NER_KEYS["blog_chunk_entities"]
    assert graph.get(mentions).parent_keys == {
        SILVER_KEYS["blog_articles_chunk"],
        MIA_KEYS["mia_articles_chunk"],
    }
    assert graph.get(NER_KEYS["entity_registry"]).parent_keys == {mentions}


def test_verified_inline_offsets_and_repairs(caplog):
    raw = dict(
        chunk_id="c",
        annotation_status="verified",
        annotated_title="<ATTRACTION>Núi Cấm</ATTRACTION>",
        annotated_text="<ACTIVITY>leo núi</ATTRACTION> <BESTTIME>sángsớm</BESTTIME>",
    )
    chunks = {"c": dict(section_title="Núi Cấm", content="leo núi sáng sớm")}
    rows, _ = validate([json.dumps(raw)], chunks)
    assert all(
        r["label_source"] == "annotation" and r["model_version"] is None for r in rows
    )
    title, activity, time = rows
    assert title["source"] == "section_title"
    assert activity["entity_type"] == "ACTIVITY"
    assert time["entity_type"] == "BEST_TIME" and time["entity_text"] == "sáng sớm"
    assert time["end_offset"] == len(chunks["c"]["content"])
    assert "using opening ACTIVITY" in caplog.text
    raw.update(annotated_title=None, annotated_text="x <ACTIVITY>leo núi</ACTIVITY>")
    chunks["c"] = dict(section_title=None, content="x. leo núi")
    assert validate([json.dumps(raw)], chunks)[0][0]["start_offset"] == 3


def test_inline_empty_and_invalid():
    raw = dict(
        chunk_id="c",
        annotation_status="verified",
        annotated_title="Núi Cấm",
        annotated_text="leo núi, leo núi",
    )
    assert validate([json.dumps(raw)], CHUNKS) == ([], ["c"])
    for change in (
        dict(annotation_status="pending"),
        dict(annotated_text="leo"),
        dict(annotated_text="<ACTIVITY>leo núi, leo núi"),
        dict(content="stale"),
        dict(annotated_title=None),
    ):
        with pytest.raises(ValueError):
            validate([json.dumps({**raw, **change})], CHUNKS)


def test_flat_inference_and_duplicate_identity():
    row = dict(
        chunk_id="c",
        label_source="inference",
        model_version="model-1",
        entities=[dict(ITEM, confidence=0.75)],
    )
    result = validate([json.dumps(row)], CHUNKS)
    assert result == (
        [
            dict(
                ITEM,
                chunk_id="c",
                label_source="inference",
                confidence=0.75,
                model_version="model-1",
            )
        ],
        [],
    )
    assert validate([json.dumps(row)], CHUNKS) == result
    with pytest.raises(ValueError, match="Duplicate mention"):
        validate([line([ITEM, dict(ITEM, confidence=0.5)])], CHUNKS)
    assert validate([line([], "inference")], CHUNKS) == ([], [])
    _, protected = validate([line([])], CHUNKS)
    with pytest.raises(ValueError, match="overwrite annotation"):
        validate([json.dumps(row)], CHUNKS, protected)
