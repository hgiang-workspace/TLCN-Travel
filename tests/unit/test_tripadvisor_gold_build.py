from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.gold.build_tripadvisor_gold import classify_existing, refresh_namespace


def test_existing_target_classification_is_fail_closed():
    assert (
        classify_existing(
            row_count=0, snapshot_ids=set(), matching_snapshot_id=None
        ).state
        == "EMPTY"
    )
    assert (
        classify_existing(row_count=4, snapshot_ids={7}, matching_snapshot_id=7).state
        == "IDENTICAL"
    )
    assert (
        classify_existing(
            row_count=4, snapshot_ids={7}, matching_snapshot_id=None
        ).state
        == "CONFLICT"
    )
    assert (
        classify_existing(
            row_count=0, snapshot_ids={7}, matching_snapshot_id=None
        ).state
        == "CONFLICT"
    )


def test_future_refresh_uses_new_build_qualified_namespace():
    assert refresh_namespace("sha256:" + "a" * 64) == "gold_v2_candidate_aaaaaaaaaaaa"
