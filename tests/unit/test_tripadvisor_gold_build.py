from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.gold.build_tripadvisor_gold import classify_existing, refresh_namespace


def test_existing_target_classification_is_fail_closed():
    assert (
        classify_existing(
            row_count=0, current_snapshot_id=None, matching_snapshot_id=None
        ).state
        == "EMPTY"
    )
    assert (
        classify_existing(
            row_count=4, current_snapshot_id=7, matching_snapshot_id=7
        ).state
        == "IDENTICAL"
    )
    assert (
        classify_existing(
            row_count=4, current_snapshot_id=7, matching_snapshot_id=None
        ).state
        == "CONFLICT"
    )
    assert (
        classify_existing(
            row_count=0, current_snapshot_id=7, matching_snapshot_id=None
        ).state
        == "CONFLICT"
    )


def test_future_refresh_uses_new_build_qualified_namespace():
    assert refresh_namespace("sha256:" + "a" * 64) == "gold_v2_candidate_aaaaaaaaaaaa"


def test_current_match_is_identical_without_history_size_requirement():
    assert (
        classify_existing(
            row_count=4, current_snapshot_id=20, matching_snapshot_id=20
        ).state
        == "IDENTICAL"
    )
    item = classify_existing(
        row_count=4, current_snapshot_id=20, matching_snapshot_id=900
    )
    assert item.state == "CONFLICT" and item.snapshot_id == 20


@pytest.fixture
def flow(monkeypatch):
    from scripts.gold import build_tripadvisor_gold as b

    spark = Mock()
    monkeypatch.setitem(
        sys.modules,
        "scripts.smoke.spark_iceberg_smoke",
        SimpleNamespace(build_spark=lambda: spark),
    )
    args = SimpleNamespace(
        silver_build_id="fixture",
        snapshot=[("fixture", 1)],
        mode="INITIAL",
        execute_writes=True,
    )
    monkeypatch.setattr(b, "parse_args", lambda: args)
    state = {t: None for t in b.TABLES}
    frames = {t: Mock() for t in b.TABLES}
    result = SimpleNamespace(
        row_counts={t: 1 for t in b.TABLES},
        payload_hashes={t: "fixture-hash" for t in b.TABLES},
    )
    monkeypatch.setattr(b, "build_gold_frames", lambda *a: ("fixture-build", frames))
    monkeypatch.setattr(b, "validate_and_collect", lambda *a: result)
    monkeypatch.setattr(
        b,
        "inspect_targets",
        lambda *a: {
            t: b.ExistingTable("EMPTY" if v is None else "IDENTICAL", v)
            for t, v in state.items()
        },
    )
    monkeypatch.setattr(b, "_current_snapshot_id", lambda _, t: state[t])
    matching = Mock(side_effect=lambda _, t, pin, result: pin)
    monkeypatch.setattr(b, "_matching_snapshot", matching)
    for i, t in enumerate(b.TABLES):
        frames[t].writeTo.return_value.append.side_effect = lambda t=t, i=i: (
            state.update({t: 20 + i})
        )
    return SimpleNamespace(
        b=b, spark=spark, state=state, frames=frames, args=args, matching=matching
    )


def output(capsys):
    return json.loads(capsys.readouterr().out.splitlines()[-1])


def test_initial_and_identical_resume_preserve_snapshots(flow, capsys):
    f = flow
    f.b.main()
    first = output(capsys)
    assert first["state"] == "VERIFIED" and len(first["committed_snapshot_ids"]) == 3
    f.args.mode = "RESUME"
    for frame in f.frames.values():
        frame.writeTo.reset_mock()
    f.b.main()
    rerun = output(capsys)
    assert rerun["snapshot_ids"] == first["snapshot_ids"]
    assert rerun["committed_snapshot_ids"] == {}
    for frame in f.frames.values():
        frame.writeTo.assert_not_called()


def test_resume_only_appends_empty_targets(flow, capsys):
    f = flow
    f.args.mode = "RESUME"
    f.state["dim_place"] = 900
    f.b.main()
    r = output(capsys)
    assert r["state"] == "VERIFIED" and r["snapshot_ids"]["dim_place"] == 900
    f.frames["dim_place"].writeTo.assert_not_called()
    assert set(r["committed_snapshot_ids"]) == set(f.b.TABLES) - {"dim_place"}


def test_commit_then_append_raises_is_reported_with_observable_id(flow, capsys):
    f = flow

    def commit_then_raise():
        f.state["dim_place"] = 20
        raise RuntimeError("append acknowledged too late")

    f.frames["dim_place"].writeTo.return_value.append.side_effect = commit_then_raise
    with pytest.raises(RuntimeError, match="acknowledged"):
        f.b.main()
    r = output(capsys)
    assert r["state"] == "PARTIAL" and r["verification_state"] == "UNVERIFIED"
    assert r["committed_snapshot_ids"] == {"dim_place": 20}
    assert r["snapshot_ids"]["dim_place"] == 20
    assert not r["unknown_commit_tables"]


def test_failure_before_snapshot_capture_observes_real_main(flow, capsys, monkeypatch):
    f = flow
    calls = 0

    def current(_, table):
        nonlocal calls
        if table == "dim_place":
            calls += 1
            if calls == 3:
                raise RuntimeError("metadata read interrupted")
        return f.state[table]

    monkeypatch.setattr(f.b, "_current_snapshot_id", current)
    with pytest.raises(RuntimeError, match="interrupted"):
        f.b.main()
    r = output(capsys)
    assert r["state"] == "PARTIAL" and r["committed_snapshot_ids"] == {"dim_place": 20}


def test_post_commit_validation_failure_is_never_verified(flow, capsys):
    f = flow
    f.matching.return_value = None
    f.matching.side_effect = None
    with pytest.raises(RuntimeError, match="validation failed"):
        f.b.main()
    r = output(capsys)
    assert r["state"] == "PARTIAL" and r["verification_state"] == "UNVERIFIED"
    assert len(r["committed_snapshot_ids"]) == 3


@pytest.mark.parametrize("changed", [False, True])
def test_unattributable_append_outcome_is_commit_unknown(flow, capsys, changed):
    f = flow

    def fail():
        if changed:
            f.state["dim_place"] = 99
        raise RuntimeError("unacknowledged append")

    f.frames["dim_place"].writeTo.return_value.append.side_effect = fail
    f.matching.side_effect = None
    f.matching.return_value = None
    with pytest.raises(RuntimeError):
        f.b.main()
    r = output(capsys)
    assert r["state"] == "COMMIT_UNKNOWN" and r["committed_snapshot_ids"] == {}
    assert r["unknown_commit_tables"] == ["dim_place"]
    assert r["snapshot_ids"]["dim_place"] == (99 if changed else None)


def test_metadata_failure_preserves_known_commits_and_original_error(
    flow, capsys, monkeypatch
):
    f = flow

    def fail():
        raise RuntimeError("second append failed")

    f.frames["fact_place_overview"].writeTo.return_value.append.side_effect = fail

    def current(_, table):
        if f.state["dim_place"] == 20 and table == "dim_place":
            # First post-append capture must succeed; subsequent error inspection fails.
            if getattr(current, "captured", False):
                raise OSError("catalog unavailable")
            current.captured = True
        return f.state[table]

    monkeypatch.setattr(f.b, "_current_snapshot_id", current)
    f.spark.stop.side_effect = OSError("cleanup failed")
    with pytest.raises(RuntimeError, match="second append"):
        f.b.main()
    r = output(capsys)
    assert r["committed_snapshot_ids"] == {"dim_place": 20}
    assert r["snapshot_ids"]["dim_place"] == 20
    assert (
        r["state"] == "COMMIT_UNKNOWN"
        and r["snapshot_read_errors"]["dim_place"] == "OSError"
    )


@pytest.mark.parametrize("mode", ["INITIAL", "RESUME"])
def test_real_conflict_blocks_before_any_append(flow, capsys, monkeypatch, mode):
    f = flow
    f.args.mode = mode
    monkeypatch.setattr(
        f.b,
        "inspect_targets",
        lambda *a: {
            t: f.b.ExistingTable("CONFLICT", 77, "BUILD_ID_MISMATCH")
            for t in f.b.TABLES
        },
    )
    with pytest.raises(RuntimeError):
        f.b.main()
    r = output(capsys)
    assert r["state"] == "PRE_WRITE_FAILED"
    for frame in f.frames.values():
        frame.writeTo.assert_not_called()


def test_schema_evolution_reads_current_columns_at_exact_main(monkeypatch):
    from scripts.gold import build_tripadvisor_gold as b

    spark = Mock()
    spark.table.return_value.columns = ["place_id", "geo_id"]
    pinned = spark.read.option.return_value.format.return_value.load.return_value
    pinned.select.return_value.collect.return_value = [
        SimpleNamespace(asDict=lambda **kw: {"place_id": "p", "geo_id": "g"})
    ]
    assert b._rows_at(spark, "dim_place", 20) == [{"place_id": "p", "geo_id": "g"}]
    spark.read.option.assert_called_once_with("snapshot-id", 20)
    pinned.select.assert_called_once_with("place_id", "geo_id")


def test_main_ref_not_numerical_max_or_historical_match():
    from scripts.gold import build_tripadvisor_gold as b

    spark = Mock()
    spark.sql.return_value.collect.return_value = [SimpleNamespace(snapshot_id=20)]
    assert b._current_snapshot_id(spark, "dim_place") == 20
    spark.sql.assert_called_once_with(
        "SELECT snapshot_id FROM travel.gold_v2.dim_place.refs WHERE name = 'main'"
    )


def test_history_without_main_fails_closed():
    from scripts.gold import build_tripadvisor_gold as b

    spark = Mock()
    spark.sql.return_value.collect.side_effect = [
        [],
        [SimpleNamespace(snapshot_id=900)],
    ]
    with pytest.raises(RuntimeError, match="main snapshot unavailable"):
        b._current_snapshot_id(spark, "dim_place")


def test_build_mismatch_not_normalized_away():
    from scripts.gold import build_tripadvisor_gold as b

    rows = [{"place_id": "p", "gold_build_id": "old-build"}]
    result = SimpleNamespace(
        row_counts={"fact_place_overview": 1}, build_id="new-build"
    )
    assert b._mismatch("fact_place_overview", rows, result) == "BUILD_ID_MISMATCH"


@pytest.mark.parametrize("mode", ["PLAN", "INITIAL", "RESUME", "REFRESH"])
def test_preflight_and_refresh_never_append(flow, capsys, mode):
    f = flow
    f.args.mode = mode
    f.args.execute_writes = mode == "REFRESH"
    f.b.main()
    report = output(capsys)
    assert report["writes_authorized"] is False
    for frame in f.frames.values():
        frame.writeTo.assert_not_called()


def test_changed_main_stops_before_append(flow, capsys, monkeypatch):
    f = flow
    monkeypatch.setattr(f.b, "_current_snapshot_id", lambda *_: 999)
    with pytest.raises(RuntimeError, match="changed before execution"):
        f.b.main()
    assert output(capsys)["state"] == "PRE_WRITE_FAILED"
    for frame in f.frames.values():
        frame.writeTo.assert_not_called()


def test_interruption_after_commit_preserves_evidence(flow, capsys):
    f = flow

    def interrupted():
        f.state["dim_place"] = 20
        raise KeyboardInterrupt()

    f.frames["dim_place"].writeTo.return_value.append.side_effect = interrupted
    with pytest.raises(KeyboardInterrupt):
        f.b.main()
    r = output(capsys)
    assert r["state"] == "PARTIAL" and r["verification_state"] == "UNVERIFIED"
    assert r["committed_snapshot_ids"] == {"dim_place": 20}
    f.spark.stop.assert_called_once()
