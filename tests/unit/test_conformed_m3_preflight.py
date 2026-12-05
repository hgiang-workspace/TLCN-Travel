"""Synthetic M3 inventory guards; no Spark, network, NLP or storage writes."""

import copy
import importlib.util
import json
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "conformed_m3_inventory_fixture",
    ROOT / "scripts/gold/plan_conformed_m3.py",
)
cli = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cli)


def manifest():
    return {
        "version": cli.VERSION,
        "source_builds": {
            s: "sha256:" + "a" * 64 for s in ("tourism_events", "tiktok")
        },
        "snapshots": {n: "6872609157556404670" for n in cli.KEYS},
        "baseline_rows": {n: 1 for n in cli.KEYS},
        "baseline_relations": {
            "comment_video_count": 1,
            "comments_without_usable_mapping": 0,
            "mapped_event_count": 1,
            "unresolved_event_count": 0,
        },
    }


def parent_report():
    inputs = {"contract_version": cli.M2_VERSION, "synthetic": True}
    counts = {name: int(name != "dim_entity") for name in cli.TABLE_BY_NAME}
    return {
        "mode": "WRITE",
        "namespace": f"travel.{cli.NAMESPACE}",
        "release_id": cli.fingerprint(inputs),
        "build_inputs": inputs,
        "table_counts": counts,
        "trino_verified": False,
        "table_snapshots": {
            n: {
                "table": f"travel.{cli.NAMESPACE}.{n}",
                "snapshot_id": "6872609157556404670",
                "row_count": count,
                "spark_snapshot_verified": True,
            }
            for n, count in counts.items()
        },
    }


def fixture():
    config = manifest()
    rows = {
        n: [{field: None for field in fields}] for n, fields in cli.REQUIRED.items()
    }
    for name, key in cli.KEYS.items():
        rows[name][0].update(
            {
                key: name,
                "silver_build_id": config["source_builds"][cli.source_for(name)],
            }
        )
    rows["tourism_event"][0].update(
        mapping_status="mapped",
        geo_id="source-target",
        date_precision="month",
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
    )
    rows["tiktok_video"][0].update(
        platform="tiktok",
        source_video_id="video-native-id",
        source_video_verified=False,
        relevance_status="unreviewed",
        keyword_mappings=[
            {
                "keyword_id": "1",
                "keyword_raw": "Fixture attraction",
                "target_province_raw": "Fixture province",
                "province_role": "search_target",
            }
        ],
        observations=[
            {
                "observation_id": "obs",
                "observed_at_utc": None,
                "like_count": 0,
                "reported_comment_count": None,
                "share_count": None,
                "view_count": 10,
            }
        ],
    )
    rows["tiktok_comment"][0].update(
        platform="tiktok",
        source_video_id="video-native-id",
        video_sk="tiktok_video",
        comment_text="❤️❤️❤️",
        dedup_basis="source_comment_id",
    )
    schemas = {
        n: [{"name": f, "type": "fixture", "nullable": True} for f in fields]
        for n, fields in cli.REQUIRED.items()
    }
    return rows, schemas, config


def test_manifest_pins_three_inputs_without_discovery_or_numeric_coercion():
    cli.validate_manifest(manifest())
    assert cli.source_for("tourism_event") == "tourism_events"
    assert cli.source_for("tiktok_comment") == "tiktok"
    with pytest.raises(ValueError, match="allowlist"):
        cli.source_for("arbitrary_table")


@pytest.mark.parametrize(
    "bad", [None, True, 6872609157556404670, 6.8726e18, "latest", "0", "01", str(2**63)]
)
def test_exact_snapshot_ids_required(bad):
    value = manifest()
    value["snapshots"]["tiktok_video"] = bad
    with pytest.raises(ValueError, match="64-bit"):
        cli.validate_manifest(value)


def test_manifest_is_complete_and_requires_integer_baselines():
    value = manifest()
    del value["snapshots"]["tourism_event"]
    with pytest.raises(ValueError, match="Incomplete"):
        cli.validate_manifest(value)
    value = manifest()
    value["baseline_rows"]["tiktok_comment"] = True
    with pytest.raises(ValueError, match="nonnegative"):
        cli.validate_manifest(value)


def test_m2_parent_accepts_empty_entity_without_manufacturing_verification():
    value = parent_report()
    before = copy.deepcopy(value)
    cli.validate_m2_report(value)
    assert value == before and value["trino_verified"] is False
    value["table_snapshots"]["dim_entity"]["spark_snapshot_verified"] = False
    with pytest.raises(ValueError, match="Invalid M2 table"):
        cli.validate_m2_report(value)


def test_parent_wrong_namespace_release_or_missing_table_is_rejected():
    for mutate in (
        lambda v: v.update(namespace="travel.gold_v2"),
        lambda v: v["build_inputs"].update(synthetic=False),
        lambda v: v["table_snapshots"].pop("dim_source"),
    ):
        value = parent_report()
        mutate(value)
        with pytest.raises(ValueError, match="complete acknowledged"):
            cli.validate_m2_report(value)


def test_inventory_keeps_emoji_comments_and_does_not_infer_locations_or_times():
    profiles, relations, details = cli.profile_rows(*fixture())
    assert all(not p["issues"] for p in profiles.values())
    assert relations["comment_video_count"] == 1
    assert details["province_groups_with_comments"] == 1
    assert details["term_extraction_performed"] is False
    assert details["video_location_inferred"] is False
    assert profiles["tiktok_video"]["observations_without_time"] == 1
    assert profiles["tiktok_video"]["source_video_verified_count"] == 0
    assert profiles["tiktok_comment"]["empty_comment_rows"] == 0


def test_duplicate_mapping_links_do_not_multiply_comment_groups():
    rows, schemas, config = fixture()
    links = rows["tiktok_video"][0]["keyword_mappings"]
    links.append(copy.deepcopy(links[0]))
    _, relations, details = cli.profile_rows(rows, schemas, config)
    assert relations["comment_video_count"] == 1
    assert details["keyword_groups_with_comments"] == 1


def test_missing_schema_duplicate_keys_and_wrong_build_stop_deeper_profiling():
    for kind in ("schema", "duplicate", "build"):
        rows, schemas, config = fixture()
        if kind == "schema":
            schemas["tiktok_video"] = [{"name": "video_sk"}]
        elif kind == "duplicate":
            rows["tiktok_video"].append(copy.deepcopy(rows["tiktok_video"][0]))
        else:
            rows["tiktok_video"][0]["silver_build_id"] = "wrong-build"
        profiles, relations, _ = cli.profile_rows(rows, schemas, config)
        assert profiles["tiktok_video"]["issues"] and not relations


def test_orphan_comment_link_is_reported_and_not_silently_dropped():
    rows, schemas, config = fixture()
    rows["tiktok_comment"][0]["video_sk"] = "missing-video"
    profiles, _, details = cli.profile_rows(rows, schemas, config)
    assert profiles["tiktok_comment"]["orphan_video_rows"] == 1
    assert profiles["tiktok_comment"]["issues"]
    assert details["issues"]


def test_conflicting_keyword_labels_and_duplicate_observations_need_review():
    rows, schemas, config = fixture()
    video = rows["tiktok_video"][0]
    video["observations"].append(copy.deepcopy(video["observations"][0]))
    video["keyword_mappings"].append(
        {**video["keyword_mappings"][0], "keyword_raw": "Other label"}
    )
    profiles, _, _ = cli.profile_rows(rows, schemas, config)
    assert profiles["tiktok_video"]["duplicate_observation_keys"] == 1
    assert profiles["tiktok_video"]["conflicting_keyword_ids"] == 1
    assert profiles["tiktok_video"]["issues"]


def test_inverted_event_dates_and_missing_mapped_geography_are_issues():
    rows, schemas, config = fixture()
    rows["tourism_event"][0].update(end_date=date(2024, 1, 1), geo_id=None)
    profiles, _, _ = cli.profile_rows(rows, schemas, config)
    assert profiles["tourism_event"]["invalid_date_rows"] == 1
    assert profiles["tourism_event"]["mapped_without_geo"] == 1
    assert profiles["tourism_event"]["issues"]


def test_inventory_has_no_write_mode_and_checked_in_pins_are_valid():
    with pytest.raises(SystemExit) as exc:
        cli.main(["--execute-writes"])
    assert exc.value.code == 2
    config = json.loads(
        (ROOT / "configs/gold/conformed_m3_inputs.json").read_text(encoding="utf-8")
    )
    cli.validate_manifest(config)
