from types import SimpleNamespace as Row

from travel_intelligence.gold.blog_search import links, priority


def test_links_preserve_aliases_and_geography():
    chunk = Row(
        chunk_id="c",
        article_id="a",
        content="Tắm biển",
        section_title="Đảo > Hòn Móng Tay",
    )
    context = Row(article_id="a", province_id="p", destination_id=43)
    mention = Row(chunk_id="c", entity_type="ATTRACTION", entity_text="Hòn  Móng Tay")
    entity = Row(
        entity_type="ATTRACTION", normalized_name="hòn móng tay", entity_id="e"
    )
    options = [
        Row(
            google_place_id="g",
            source_entity_ids=["e", "alias"],
            province_id=p,
            destination_id=d,
            name="Hòn Móng Tay",
        )
        for p, d in (("p", 43), ("other", 43), ("p", 44))
    ]
    assert links([chunk], [context], [mention, mention], [entity], options) == [
        ("c", "e", "g", "p", 43, 1)
    ]
    assert priority("Dạo hồ", "Khám phá", ["Hồ"]) == 2
    assert priority(None, "Dạo hồ", ["Hồ"]) == 3
    assert priority(None, "Dạo phố", ["Hồ"]) == 4


def test_blog_search_job_selection():
    import pytest

    pytest.importorskip("dagster")
    from orchestration.dagster.blog_assets import BRONZE_KEY
    from orchestration.dagster.blog_search_assets import (
        BRONZE,
        INDEX,
        INPUTS,
        MAPPING,
        blog_index,
        blog_mapping,
        blog_search_full_pipeline,
    )
    from orchestration.dagster.definitions import BLOG_ASSETS, NER_ASSETS
    from orchestration.dagster.googlemap_assets import maps_bronze, maps_silver

    assets = [
        *BLOG_ASSETS,
        *NER_ASSETS,
        maps_bronze,
        maps_silver,
        blog_mapping,
        blog_index,
    ]
    assert blog_search_full_pipeline.selection.resolve(assets) == {
        BRONZE_KEY,
        BRONZE,
        *INPUTS,
        MAPPING,
        INDEX,
    }


def test_metadata_update_preserves_vector_and_retry_is_noop(monkeypatch):
    from scripts.qdrant import blog_search as job

    client = Row(collection=lambda _: True)
    model = Row(
        model_fingerprint="model",
        config_fingerprint="config",
        chunks=lambda text: [Row(index=0, text=text)],
    )
    point = job.point_id(job.NAME, "blog", "chunk", 0)
    current = {point: dict(passage="text", embedding="model:config", places=[])}
    document = dict(content="text", chunk_id="chunk", places=[{"rating": 4.5}])
    monkeypatch.setattr(job, "snapshots", lambda _: {"snapshot": 1})
    monkeypatch.setattr(job, "documents", lambda _: {"chunk": document})
    monkeypatch.setattr(job, "stored", lambda _: current.copy())

    def update(method, path, body):
        assert method == "POST" and path.endswith("/points/batch?wait=true")
        for operation in body["operations"]:
            value = operation["overwrite_payload"]
            current[value["points"][0]] = value["payload"]

    client._request = update
    assert job.publish(client, model, 1)["metadata_updated"] == 1
    result = job.publish(client, model, 1)
    assert result["status"] == "skipped"
    assert result["rows_updated"] == 0


def test_ranking_uses_best_passage_and_counts_articles_once():
    from travel_intelligence.qdrant.blog import place_ranking

    place = dict(
        google_place_id="g", province_id="p", destination_id=1, name="Bãi biển Ông Lang"
    )
    hit = dict(
        chunk_id="c",
        article_id="a",
        score=1,
        section_title="Đi lại",
        passage="Đi tàu",
        places=[place],
        entities=[
            dict(entity_id="e", entity_type="ATTRACTION", entity_text="Bãi Ông Lang")
        ],
    )
    direct = dict(hit, chunk_id="d", section_title="Phú Quốc > Bãi Ông Lang", score=0.9)
    related = dict(
        hit, chunk_id="b", article_id="b", passage="Đến Bãi Ông Lang", score=0.7
    )
    result = place_ranking(
        [hit, direct, related, related], "Đi Bãi Ông Lang?", {("g", "p", 1): {"e"}}
    )
    assert len(result) == 1
    assert result[0]["chunks"] == ["d", "c", "b"]
    assert result[0]["score"] == 58.5 + 20 + 10 + 2.5
    assert result[0]["article_count"] == 2
    assert place_ranking([hit], "Đi tàu", {})[0]["score"] == 65


def test_place_pages_count_unique_features_and_keep_top_chunk():
    from travel_intelligence.qdrant.blog import place_page

    places = [{"google_place_id": str(i)} for i in range(21)]
    hits = [
        {"chunk_id": "a", "places": places},
        {"chunk_id": "b", "places": places[:1]},
    ]
    ranking = [
        {**place, "chunks": ["b", "a"] if i == 0 else ["a"]}
        for i, place in enumerate(places)
    ]
    first = place_page(hits, ranking, 0, 20)
    last = place_page(hits, ranking, 20, 20)
    assert first["total"] == last["total"] == 21
    assert len(first["items"]) == 20 and len(last["items"]) == 1
    assert first["items"][0]["primary"] == "b"
    assert [x["place"] for x in first["items"] + last["items"]] == places
    assert not place_page(hits, ranking, 40, 20)["items"]


def test_name_priority_before_paging_keeps_semantic_order_within_tiers():
    from travel_intelligence.qdrant.blog import place_page, place_ranking

    def hit(key, name, score):
        return dict(
            chunk_id=key,
            article_id=key,
            section_title="",
            passage="",
            score=score,
            entities=[
                dict(entity_id="e", entity_type="ATTRACTION", entity_text="Đảo Ngọc")
            ],
            places=[
                dict(google_place_id=key, name=name, province_id="p", destination_id=1)
            ],
        )

    hits = [
        hit("other", "Bãi Sao", 1),
        hit("partial", "Bến tàu Đảo Ngọc", 0.9),
        hit("short", "Đảo", 0.7),
        hit("alias", "Phú Quốc", 0.5),
        hit("ascii", "Dao Ngoc", 0.4),
        hit("exact", "Đảo Ngọc", 0.1),
    ]
    aliases = {("alias", "p", 1): {"e"}}

    def rank(query):
        return place_ranking(hits, query, aliases, prefer_names=True)

    ranked = rank("  ĐẢO - Ngọc! ")
    assert [r["google_place_id"] for r in ranked] == [
        "exact",
        "ascii",
        "alias",
        "short",
        "partial",
        "other",
    ]
    assert place_page(hits, ranked, 0, 1)["items"][0]["primary"] == "exact"
    assert rank("dao ngoc")[0]["google_place_id"] == "ascii"
    assert rank("Bến tàu Đảo Ngọc")[0]["google_place_id"] == "partial"
    assert rank("Đến Phú Quốc chơi")[0]["google_place_id"] == "alias"
    assert rank("ben tau")[0]["google_place_id"] == "partial"
    for query in ("ngắm hoàng hôn", "ngọ", "!!!"):
        assert rank(query) == place_ranking(hits, query, aliases)
