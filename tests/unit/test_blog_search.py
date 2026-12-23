from types import SimpleNamespace as Row

from travel_intelligence.gold.blog_search import links, priority


def test_destination_and_tag_filters():
    from travel_intelligence.qdrant.blog import lookup

    def search(name, vector, *, query_filter, limit):
        filters = {f["key"]: f["match"] for f in query_filter["must"]}
        assert filters["contexts[].destination_id"] == {"value": 78}
        assert filters["contexts[].province_id"] == {"value": "lam-dong"}
        assert filters.get("entities[].entity_type") == expected
        return []

    for kind, expected in (
        (None, None),
        ("ATTRACTION", {"value": "ATTRACTION"}),
        ("SERVICE", {"value": "SERVICE"}),
        ("OTHER", {"any": ["FOOD", "ACTIVITY", "TRANSPORT", "FACILITY"]}),
    ):
        client = Row(search_points=search)
        lookup(client, [[1.0]], 20, "lam-dong", 78, kind, places_only=True)


def test_similar_places_use_stored_vectors_tags_and_exact_geography():
    from travel_intelligence.qdrant.blog import similar_places

    def place(key, province="p", destination=17):
        return dict(
            google_place_id=key,
            name=key,
            province_id=province,
            destination_id=destination,
            images=[],
            match_priority=1,
        )

    def doc(key, places, interest="swim"):
        return dict(
            chunk_id=key,
            places=places,
            contexts=[dict(province_id="p", destination_id=17)],
            entities=[dict(entity_id=interest, entity_type="ACTIVITY")],
        )

    def scroll(*args):
        return {
            "result": {
                "points": [{"payload": doc("a", [place("current")])}],
                "next_page_offset": None,
            }
        }

    def search(name, vector, *, query_filter, limit):
        assert vector == [0.2, 0.8]
        assert {"key": "chunk_id", "match": {"any": ["a"]}} in query_filter["must_not"]
        return [
            dict(score=1, payload=doc("a", [place("same-chunk")])),
            dict(
                score=1,
                payload=doc(
                    "b",
                    [
                        place("current"),
                        place("wrong-province", "q"),
                        place("wrong-destination", destination=18),
                    ],
                ),
            ),
            dict(score=0.95, payload=doc("c", [place("semantic")], "hike")),
            dict(score=0.8, payload=doc("d", [place("mia-swim")])),
            dict(score=0.6, payload=doc("e", [place("mia-swim")])),
            dict(score=0.2, payload=doc("f", [place(str(i)) for i in range(8)])),
        ]

    client = Row(
        _request=scroll,
        retrieve_points=lambda *_: [
            dict(vector=[0.2, 0.8], payload=doc("a", [place("current")]))
        ],
        search_points=search,
    )
    cards = similar_places(client, "current")
    keys = [item["place"]["google_place_id"] for item in cards]
    assert keys == ["mia-swim", "semantic", "0", "1", "2", "3"]
    assert cards[0]["primary"] == "d"
    assert similar_places(client, "current", "p", 99) == []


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
        ENTITY_MAPPING,
        INDEX,
        INPUTS,
        MAPPING,
        blog_entity_mapping,
        blog_index,
        blog_mapping,
        blog_search_full_pipeline,
    )
    from orchestration.dagster.definitions import BLOG_ASSETS, NER_ASSETS
    from orchestration.dagster.googlemap_assets import maps_bronze, maps_silver
    from orchestration.dagster.mia_assets import MIA_ASSETS

    assets = [
        *MIA_ASSETS,
        *BLOG_ASSETS,
        *NER_ASSETS,
        maps_bronze,
        maps_silver,
        blog_entity_mapping,
        blog_mapping,
        blog_index,
    ]
    assert blog_search_full_pipeline.selection.resolve(assets) == {
        BRONZE_KEY,
        *(asset.key for asset in MIA_ASSETS),
        BRONZE,
        *INPUTS,
        ENTITY_MAPPING,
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
    document = dict(
        content="text",
        chunk_id="chunk",
        entities=[],
        places=[{"rating": 4.5, "images": ["images/1.jpg"]}, {"images": []}],
    )
    empty = dict(
        content="must not embed",
        places=[{"images": [None, " "]}],
        section_images=["unrelated.jpg"],
        entities=[],
    )
    monkeypatch.setattr(job, "snapshots", lambda _: {"snapshot": 1})
    monkeypatch.setattr(
        job, "documents", lambda _: [{"chunk": document, "empty": empty}]
    )
    monkeypatch.setattr(
        job, "stored", lambda _: {k: job.signature(v) for k, v in current.items()}
    )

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
    assert result["skipped_without_images"] == 1
    assert len(current[point]["places"]) == 1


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

    hits[3]["places"][0]["aliases"] = ["Đảo ngọc phương Nam"]
    assert rank("Đảo ngọc phương Nam")[0]["google_place_id"] == "alias"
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


def test_mia_places_use_section_evidence_and_keep_maps_links():
    from scripts.qdrant.blog_search import mia_places

    def document(destination):
        return dict(
            contexts=[dict(province_id="p", destination_id=destination)],
            entities=[
                dict(entity_type="ATTRACTION", entity_text=name, entity_id=name)
                for name in ("Hồ Xuân Hương", "Thác Datanla")
            ],
            places=[],
            section_index=1,
            section_title="Đà Lạt",
            content="Hồ Xuân Hương và Thác Datanla",
            source_url="https://mia.vn/",
        )

    photos = [
        dict(
            section_index=1, path="mia/images/1/1.jpg", alt="thác datanla", names=set()
        ),
        dict(section_index=1, path="mia/images/1/2.jpg", alt="", names=set()),
    ]
    mapped = {"images": ["images/maps.jpg"]}
    keys = []
    for destination in (1, 2):
        doc = document(destination)
        mia_places(doc, {"Hồ Xuân Hương": [mapped]}, photos)
        (place,) = doc["places"]
        assert place["images"] == ["mia/images/1/1.jpg"]
        assert place["rating"] is place["address"] is place["latitude"] is None
        keys.append(place["google_place_id"])
    assert keys[0] != keys[1]
    assert mapped["images"] == ["images/maps.jpg"]
    doc = document(1)
    mia_places(doc, {"Thác Datanla": [mapped]}, photos, resolved_only=True)
    assert mapped["images"] == ["images/maps.jpg", "mia/images/1/1.jpg"]
    assert not doc["places"]
    doc = document(1)
    mia_places(doc, {}, photos, resolved_only=True)
    assert not doc["places"]
    assert doc["entities"][1]["images"] == ["mia/images/1/1.jpg"]


def test_image_names_match_non_attraction_tags_within_article():
    from scripts.qdrant.blog_search import image_names, mia_places

    doc = dict(
        contexts=[dict(province_id="p", destination_id=17)],
        section_index=2,
        section_title="Gợi ý",
        places=[],
        entities=[
            dict(entity_type=tag, entity_id=tag, entity_text=name)
            for tag, name in [
                ("FOOD", "Bánh mì"),
                ("ACTIVITY", "Lặn biển"),
                ("SERVICE", "Thuê xe"),
                ("TRANSPORT", "Xe"),
                ("ADDRESS", "Quận 8"),
            ]
        ],
    )
    photos = [
        dict(section_index=section, path=path, alt="", names=image_names(url))
        for section, path, url in [
            (None, "a", "https://mia.vn/banh-mi-2-1696412924.jpg?size=large"),
            (2, "b", "B%C3%A1nh%20m%C3%AC.jpg"),
            (1, "c", "lan-bien.jpg"),
            (2, "d", "thue-xe-1.jpg"),
            (2, "e", "quan-8-1696412924.png"),
        ]
    ]
    mia_places(doc, {}, photos)
    assert [e.get("images") for e in doc["entities"]] == [
        ["b", "a"],
        ["c"],
        ["d"],
        None,
        ["e"],
    ]
    assert not doc["places"]


def test_heading_does_not_claim_photo_matched_to_food():
    from scripts.qdrant.blog_search import mia_places

    doc = dict(
        contexts=[dict(province_id="p", destination_id=17)],
        section_index=1,
        section_title="Chợ Đà Lạt",
        places=[],
        entities=[
            dict(entity_type="ATTRACTION", entity_id="a", entity_text="Chợ Đà Lạt"),
            dict(entity_type="FOOD", entity_id="f", entity_text="Bánh mì"),
        ],
    )
    mia_places(
        doc, {}, [dict(section_index=1, path="food.jpg", names={"banh mi"}, alt="")]
    )
    assert doc["entities"][1]["images"] == ["food.jpg"]
    assert "images" not in doc["entities"][0]
    assert not doc["places"]


def test_entity_cards_filter_images_and_scope_detail_by_destination():
    from travel_intelligence.qdrant.blog import entity_cards, place_detail

    food = dict(
        entity_id="sha256:" + "a" * 64,
        entity_type="FOOD",
        entity_text="Xôi cadé",
        images=["mia/images/1/1.jpg"],
    )
    doc = dict(
        chunk_id="c",
        source_url="https://mia.vn/",
        places=[],
        entities=[food, dict(food, images=[]), dict(food, entity_type="SERVICE")],
        contexts=[dict(destination_id=i, province_id="p") for i in (1, 2)],
    )
    first, second = entity_cards(doc, ("FOOD",))
    key = first["google_place_id"]
    assert first["name"] == "Xôi cadé" and key != second["google_place_id"]
    assert not list(entity_cards(doc, ("FOOD",), province="other"))
    client = Row(
        _request=lambda *_: {
            "result": {
                "points": [{"payload": dict(doc, entities=[food])}] * 2,
                "next_page_offset": None,
            }
        }
    )
    assert place_detail(client, key, destination=2) == []
    ((place, chunk),) = place_detail(client, key)
    assert place == first
    assert chunk["contexts"] == doc["contexts"][:1]


def test_entity_lookup_includes_exact_match_and_requires_own_image():
    from travel_intelligence.qdrant.blog import lookup

    def search(name, vec, *, limit, query_filter):
        filters = {v["key"]: v["match"] for v in query_filter["must"]}
        assert filters["entities[].entity_type"] == {"any": ["FOOD"]}
        exact = "entities[].entity_id" in filters
        return [
            dict(
                score=0.5,
                payload=dict(
                    chunk_id="food" if exact else "other",
                    source_url="https://mia.vn/",
                    contexts=[dict(destination_id=29, province_id="p")],
                    places=[],
                    entities=[
                        dict(
                            entity_id="f",
                            entity_text="Xôi cadé",
                            entity_type="FOOD",
                            images=["cake.jpg"] if exact else [],
                        ),
                        dict(
                            entity_id="s",
                            entity_text="Cafe",
                            entity_type="SERVICE",
                            images=["service.jpg"],
                        ),
                    ],
                ),
            )
        ]

    results = lookup(
        Row(search_points=search), [[1]], 20, card_types=("FOOD",), exact_ids=("f",)
    )
    assert len(results) == 1
    assert [p["name"] for p in results[0]["places"]] == ["Xôi cadé"]
