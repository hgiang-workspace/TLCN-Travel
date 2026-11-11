"""Silver writer contract tests with in-memory Spark/MinIO doubles only.

No real Spark write, database call, object-store request or Dagster checkpoint.
The post-commit reporting assertions enforce the standalone safety contract.
"""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("dagster", reason="use existing Spark-enabled Dagster environment")

from orchestration.dagster import jobs  # noqa: E402
from scripts.silver import load_multisource_v2 as loader  # noqa: E402
from travel_intelligence.ingestion.bronze_read import BronzeConsistencyError  # noqa: E402


@pytest.fixture
def flow(monkeypatch):
    # Synthetic control-flow fixtures. Authoritative data verifiers are mocked;
    # these tests do NOT establish correctness on the full production corpus.
    targets = loader.LOAD_ORDER
    spark = Mock()
    row = Mock()
    row.asDict.return_value = {"source_record_sk": "fixture-tripadvisor"}
    spark.table.return_value.filter.return_value.collect.return_value = [row] * 4003
    assembly = SimpleNamespace(
        build_id="fixture-build",
        row_counts={t: 1 for t in targets},
        payload_hashes={t: "fixture-hash" for t in targets},
    )
    state = {t: i + 10 for i, t in enumerate(targets)}
    plans = {
        t: {"state": "APPEND_MISSING", "missing": 1, "rows": ({"fixture": t},)}
        for t in targets
    }
    order = []
    monkeypatch.setattr(
        loader,
        "parse_args",
        lambda: SimpleNamespace(
            manifest_key=["fixture-foody", "fixture-tiktok", "fixture-vexere"],
            execute_writes=True,
        ),
    )  # Only the fully mocked standalone below.
    monkeypatch.setattr(loader, "_required", lambda _: "fixture-credential")
    monkeypatch.setattr(loader, "Minio", Mock())
    monkeypatch.setattr(loader, "MinioObjectStore", Mock())
    from travel_intelligence.ingestion.bronze_read import BronzeObjectPin

    pins = tuple(
        BronzeObjectPin(
            f"fixture-{source}",
            "sha256:" + "a" * 64,
            f"{source}.parquet",
            "sha256:" + "b" * 64,
        )
        for source in ("foody", "tiktok", "vexere")
    )
    monkeypatch.setattr(loader, "pin_bronze_objects", lambda *a: pins)
    reader = Mock()
    monkeypatch.setattr(loader, "BronzeSnapshotReader", lambda *a, **kw: reader)
    prepare = Mock(return_value=assembly)
    monkeypatch.setattr(loader, "prepare", prepare)
    build_spark = Mock(return_value=spark)
    monkeypatch.setattr(loader, "build_spark", build_spark)
    monkeypatch.setattr(loader, "table_payload_hash", lambda *a: "fixture-hash")
    monkeypatch.setattr(loader, "_expected_schemas", lambda *a: {})
    monkeypatch.setattr(loader, "_preflight_table_state", lambda *a: plans)

    def snapshots(_spark, namespace, tables):
        if namespace == loader.TARGET_NAMESPACE and set(tables) <= set(targets):
            return {t: state[t] for t in tables}
        return {t: 7 for t in tables}  # unchanged protected-table evidence

    def append(_spark, table, rows, schema):
        order.append("append:" + table)
        state[table] += 100
        return state[table]

    append_spy = Mock(side_effect=append)
    monkeypatch.setattr(loader, "_snapshot_ids", snapshots)
    monkeypatch.setattr(loader, "_append", append_spy)
    verify_spark = Mock(side_effect=lambda *a: order.append("verify_spark") or {})
    verify_trino = Mock(side_effect=lambda *a: order.append("verify_trino") or {})
    monkeypatch.setattr(loader, "_verify_spark", verify_spark)
    monkeypatch.setattr(loader, "_verify_trino", verify_trino)
    return SimpleNamespace(
        spark=spark,
        state=state,
        plans=plans,
        order=order,
        append=append_spy,
        verify_spark=verify_spark,
        verify_trino=verify_trino,
        prepare=prepare,
        build_spark=build_spark,
        reader=reader,
        pins=pins,
        snapshots=snapshots,
    )


def reports(capsys):
    output = capsys.readouterr()
    return [
        json.loads(line)
        for line in (output.out + output.err).splitlines()
        if line.startswith("{")
    ]


@pytest.mark.parametrize("mode", ["success", "skip", "resume"])
def test_same_standalone_run_validates_success_skip_and_missing_only_resume(
    flow, capsys, mode
):
    before = dict(flow.state)
    skipped = set(
        loader.LOAD_ORDER
        if mode == "skip"
        else loader.LOAD_ORDER[:2]
        if mode == "resume"
        else ()
    )
    for table in skipped:
        flow.plans[table] = {"state": "SKIP_IDENTICAL", "missing": 0, "rows": ()}
    loader.main()
    result = reports(capsys)[0]
    assert result["state"] == "COMMITTED_VERIFIED"
    assert result["snapshot_ids"] == flow.state
    assert result["protected_snapshots_unchanged"] is True
    assert [c.args[1] for c in flow.append.call_args_list] == [
        t for t in loader.LOAD_ORDER if t not in skipped
    ]
    assert all(flow.state[t] == before[t] for t in skipped)
    assert flow.order[-2:] == ["verify_spark", "verify_trino"]
    flow.verify_spark.assert_called_once()
    flow.verify_trino.assert_called_once()
    flow.spark.stop.assert_called_once()
    flow.spark.createDataFrame.assert_not_called()  # All writes were mocked.


def test_invalid_manifest_fails_before_spark(flow):
    flow.prepare.side_effect = BronzeConsistencyError("invalid manifest")
    with pytest.raises(BronzeConsistencyError):
        loader.main()
    flow.build_spark.assert_not_called()
    flow.append.assert_not_called()


def test_spark_commit_failure_reports_actual_partial_ids_without_retry(flow, capsys):
    original = flow.append.side_effect

    def fail_after_first(spark, table, rows, schema):
        if table == loader.LOAD_ORDER[1]:
            raise OSError("fixture Spark failure")
        return original(spark, table, rows, schema)

    flow.append.side_effect = fail_after_first
    with pytest.raises(OSError):
        loader.main()
    result = reports(capsys)[0]
    assert result["state"] == "PARTIAL"
    assert result["snapshot_ids"] == flow.state
    assert flow.append.call_count == 2
    flow.verify_spark.assert_not_called()
    flow.spark.stop.assert_called_once()


@pytest.mark.parametrize("stage", ["verify_spark", "verify_trino"])
def test_post_commit_validation_failure_must_report_actual_snapshot_map(
    flow, capsys, stage
):
    getattr(flow, stage).side_effect = RuntimeError("fixture post-commit failure")
    with pytest.raises(RuntimeError):
        loader.main()
    result = reports(capsys)
    assert all(r.get("state") != "COMMITTED_VERIFIED" for r in result)
    flow.spark.stop.assert_called_once()
    assert any(
        r.get("state") == "PARTIAL" and r.get("snapshot_ids") == flow.state
        for r in result
    ), "Committed snapshots missing after post-commit validation failure"


def test_cancellation_stops_standalone_without_retry_or_false_verified(flow, capsys):
    flow.append.side_effect = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        loader.main()
    assert not any(r.get("state") == "COMMITTED_VERIFIED" for r in reports(capsys))
    assert flow.append.call_count == 1
    flow.spark.stop.assert_called_once()


@pytest.mark.parametrize(
    "existing,candidate,expected",
    [
        (
            [{"source_record_sk": "same"}],
            [{"source_record_sk": "same"}],
            "SKIP_IDENTICAL",
        ),
        (
            [{"source_record_sk": "same"}],
            [{"source_record_sk": "same"}, {"source_record_sk": "missing"}],
            "APPEND_MISSING",
        ),
    ],
)
def test_actual_existing_row_preflight_selects_skip_or_only_missing(
    monkeypatch, existing, candidate, expected
):
    spark = Mock()
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(tableName="source_record")
    ]
    spark.table.return_value.collect.return_value = [
        Mock(asDict=lambda r=r, **_: r) for r in existing
    ]
    monkeypatch.setattr(loader, "LOAD_ORDER", ("source_record",))
    monkeypatch.setattr(
        loader, "_candidate_rows", lambda _: {"source_record": candidate}
    )
    monkeypatch.setattr(loader, "_schema_signature", lambda _: ())
    monkeypatch.setattr(
        loader, "_row_hash", lambda row, key: json.dumps(row, sort_keys=True)
    )
    plan = loader._preflight_table_state(spark, Mock(), {"source_record": Mock()})
    assert plan["source_record"]["state"] == expected
    assert plan["source_record"]["rows"] == tuple(
        r for r in candidate if r not in existing
    )


def test_dagster_writer_requires_expected_pins_before_submission(monkeypatch):

    prepare = Mock()
    runner = Mock()
    monkeypatch.setattr(jobs, "_prepare_multisource", prepare)
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    result = jobs.load_multisource_silver_v2.execute_in_process(
        run_config={
            "ops": {
                "multisource_loading": {
                    "config": {"manifest_keys": ["a", "b", "c"], "execute_writes": True}
                }
            }
        },
        raise_on_error=False,
    )
    assert not result.success
    assert not any(
        e.event_type_value == "ASSET_MATERIALIZATION" for e in result.all_events
    )
    prepare.assert_not_called()
    runner.assert_not_called()
    assert jobs.multisource_loading.retry_policy.max_retries == 0


def test_bronze_content_change_after_pinning_is_rejected():
    from travel_intelligence.ingestion.bronze_read import (
        BronzeSnapshotReader,
        pin_bronze_objects,
    )

    objects = {
        "fixture.json": json.dumps(
            {
                "source_id": "foody",
                "status": "success",
                "contract_version": "bronze-contract-v2",
                "schema_version": "bronze-v2",
                "parquet_key": "fixture.parquet",
            }
        ).encode(),
        "fixture.parquet": b"fixture bytes, not a real Parquet dataset",
    }
    store = Mock(get=lambda key: objects.get(key))
    pins = pin_bronze_objects(store, ["fixture.json"])
    objects["fixture.parquet"] = b"changed fixture bytes"
    with pytest.raises(BronzeConsistencyError, match="hash mismatch"):
        BronzeSnapshotReader(store, allowed_sources=("foody",)).verify(pins)


def test_actual_preflight_rejects_conflicting_payload_without_append(monkeypatch):
    spark = Mock()
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(tableName="source_record")
    ]
    spark.table.return_value.collect.return_value = [
        Mock(asDict=lambda **_: {"source_record_sk": "same", "payload": "old"})
    ]
    monkeypatch.setattr(loader, "LOAD_ORDER", ("source_record",))
    monkeypatch.setattr(
        loader,
        "_candidate_rows",
        lambda _: {
            "source_record": [{"source_record_sk": "same", "payload": "changed"}]
        },
    )
    monkeypatch.setattr(loader, "_schema_signature", lambda _: ())
    monkeypatch.setattr(
        loader, "_row_hash", lambda row, key: json.dumps(row, sort_keys=True)
    )
    with pytest.raises(RuntimeError, match="conflicting existing payload"):
        loader._preflight_table_state(spark, Mock(), {"source_record": Mock()})
    spark.createDataFrame.assert_not_called()


def test_commit_then_raise_is_observed_without_inventing_acknowledgement(flow, capsys):
    original = flow.append.side_effect

    def commit_then_raise(*args):
        original(*args)
        raise OSError("fixture acknowledgement lost after commit")

    flow.append.side_effect = commit_then_raise
    with pytest.raises(OSError):
        loader.main()
    report = reports(capsys)[0]
    assert report["state"] == "PARTIAL"
    assert report["snapshot_ids"] == flow.state
    assert report["committed_snapshot_ids"] == {}  # No acknowledgement returned.
    assert report["verification_state"] == "UNVERIFIED"
    assert flow.append.call_count == 1


def test_failed_write_with_no_observed_change_is_commit_unknown(flow, capsys):
    flow.append.side_effect = OSError("fixture failed write")
    with pytest.raises(OSError):
        loader.main()
    report = reports(capsys)[0]
    assert report["state"] == "COMMIT_UNKNOWN"
    assert report["committed_snapshot_ids"] == {}
    assert report["snapshot_ids"] == flow.state


def test_metadata_failure_preserves_confirmed_ids_and_unknowns(
    flow, monkeypatch, capsys
):
    original = flow.append.side_effect
    first, second = loader.LOAD_ORDER[:2]

    def fail_second(*args):
        if args[1] == second:
            raise OSError("fixture append failure")
        return original(*args)

    def snapshots(spark, namespace, tables):
        if tuple(tables) in {(first,), (second,)}:
            raise OSError("fixture metadata unavailable")
        return flow.snapshots(spark, namespace, tables)

    flow.append.side_effect = fail_second
    monkeypatch.setattr(loader, "_snapshot_ids", snapshots)
    with pytest.raises(OSError, match="append failure"):
        loader.main()
    report = reports(capsys)[0]
    assert report["state"] == "PARTIAL"
    assert report["committed_snapshot_ids"] == {first: flow.state[first]}
    assert report["snapshot_ids"][first] == flow.state[first]
    assert report["snapshot_ids"][second] is None
    assert set(report["snapshot_read_errors"]) == {first, second}
    assert (
        report["snapshot_ids"][loader.LOAD_ORDER[-1]]
        == flow.state[loader.LOAD_ORDER[-1]]
    )


def test_changed_input_after_preflight_fails_before_any_mutation(flow, capsys):
    flow.reader.verify.side_effect = BronzeConsistencyError(
        "Bronze manifest hash mismatch"
    )
    with pytest.raises(BronzeConsistencyError, match="hash mismatch"):
        loader.main()
    flow.append.assert_not_called()
    flow.spark.sql.assert_not_called()
    report = reports(capsys)[0]
    assert report["state"] == "PRE_WRITE_FAILED"
    assert report["attempted_tables"] == []
    # prepare and all boundary checks use the same pins, never newly resolved content.
    assert flow.prepare.call_args.kwargs["expected_pins"] == flow.pins
    assert flow.reader.verify.call_args.args[0] == flow.pins


def test_input_change_between_commits_stops_and_reports_partial(flow, capsys):
    # Initial boundary, first append boundary, then second append boundary fails.
    flow.reader.verify.side_effect = [
        None,
        None,
        BronzeConsistencyError("hash mismatch"),
    ]
    with pytest.raises(BronzeConsistencyError):
        loader.main()
    report = reports(capsys)[0]
    assert report["state"] == "PARTIAL"
    assert flow.append.call_count == 1
    assert report["committed_snapshot_ids"] == {
        loader.LOAD_ORDER[0]: flow.state[loader.LOAD_ORDER[0]]
    }


def test_expected_pin_file_binds_caller_inputs_without_repinning(
    flow, monkeypatch, tmp_path, capsys
):
    path = tmp_path / "expected-pins.json"
    path.write_text(json.dumps([vars(pin) for pin in flow.pins]))
    monkeypatch.setattr(
        loader,
        "parse_args",
        lambda: SimpleNamespace(
            manifest_key=[p.manifest_key for p in flow.pins],
            expected_pins=path,
            execute_writes=True,
        ),
    )  # All Spark/MinIO writes remain mocked.
    repin = Mock(side_effect=AssertionError("must not replace caller pins"))
    monkeypatch.setattr(loader, "pin_bronze_objects", repin)
    loader.main()
    repin.assert_not_called()
    assert flow.prepare.call_args.kwargs["expected_pins"] == flow.pins
    assert reports(capsys)[0]["bronze_pins"] == [vars(pin) for pin in flow.pins]


def test_wrong_expected_manifest_set_fails_before_spark(flow, monkeypatch, tmp_path):
    path = tmp_path / "wrong-pins.json"
    path.write_text(json.dumps([vars(flow.pins[0])]))
    monkeypatch.setattr(
        loader,
        "parse_args",
        lambda: SimpleNamespace(
            manifest_key=[p.manifest_key for p in flow.pins],
            expected_pins=path,
            execute_writes=True,
        ),
    )
    with pytest.raises(BronzeConsistencyError, match="exact manifest set"):
        loader.main()
    flow.prepare.assert_not_called()
    flow.build_spark.assert_not_called()


def test_current_snapshot_reporting_uses_refs_not_largest_historical_id():
    spark = Mock()
    spark.sql.side_effect = [
        Mock(collect=lambda: [SimpleNamespace(tableName="foody_place")]),
        Mock(collect=lambda: [SimpleNamespace(snapshot_id=20)]),
    ]
    assert loader._snapshot_ids(spark, "travel.silver_v2", ("foody_place",)) == {
        "foody_place": 20
    }
    spark.catalog.refreshTable.assert_called_once_with("travel.silver_v2.foody_place")
    assert ".refs WHERE name = 'main'" in spark.sql.call_args.args[0]


def test_cleanup_failure_does_not_replace_original_write_failure(flow, capsys):
    flow.append.side_effect = OSError("original write failure")
    flow.spark.stop.side_effect = RuntimeError("cleanup failure")
    with pytest.raises(OSError, match="original write failure"):
        loader.main()
    assert reports(capsys)[0]["state"] == "COMMIT_UNKNOWN"


def test_cancellation_after_commit_reports_actual_ids(flow, capsys):
    original = flow.append.side_effect

    def cancel_after_commit(*args):
        original(*args)
        raise KeyboardInterrupt

    flow.append.side_effect = cancel_after_commit
    with pytest.raises(KeyboardInterrupt):
        loader.main()
    report = reports(capsys)[0]
    assert report["state"] == "PARTIAL"
    assert report["snapshot_ids"] == flow.state
    assert report["failure_type"] == "KeyboardInterrupt"
    flow.spark.stop.assert_called_once()


@pytest.mark.parametrize("changed", ["manifest", "parquet"])
def test_real_prepare_rejects_changed_caller_pins_without_repin(monkeypatch, changed):
    from travel_intelligence.ingestion.bronze_read import pin_bronze_objects

    objects = {}
    keys = []
    for source, count in loader.EXPECTED_MANIFEST_COUNTS.items():
        key = f"fixture-{source}.json"
        keys.append(key)
        objects[key] = json.dumps(
            {
                "source_id": source,
                "row_count": count,
                "status": "success",
                "contract_version": "bronze-contract-v2",
                "schema_version": "bronze-v2",
                "parquet_key": f"fixture-{source}.parquet",
            }
        ).encode()
        objects[f"fixture-{source}.parquet"] = (
            b"not parsed: hash validation fails first"
        )
    store = Mock(get=lambda key: objects.get(key))
    pins = pin_bronze_objects(store, keys)
    key = keys[0] if changed == "manifest" else "fixture-foody.parquet"
    objects[key] += b" "
    repin = Mock(side_effect=AssertionError("caller pins must not be replaced"))
    monkeypatch.setattr(loader, "pin_bronze_objects", repin)
    with pytest.raises(BronzeConsistencyError, match="hash mismatch"):
        loader.prepare(store, keys, expected_pins=pins)
    repin.assert_not_called()


@pytest.mark.parametrize("external_pins", [False, True])
def test_cli_is_backward_compatible_with_optional_expected_pins(
    monkeypatch, external_pins
):
    import sys

    args = [
        "load_multisource_v2.py",
        "--manifest-key",
        "a",
        "--manifest-key",
        "b",
        "--manifest-key",
        "c",
        "--execute-writes",
    ]
    if external_pins:
        args += ["--expected-pins", "fixture-pins.json"]
    monkeypatch.setattr(sys, "argv", args)
    parsed = loader.parse_args()  # Parser only, no Spark or writer invocation.
    assert parsed.manifest_key == ["a", "b", "c"]
    assert parsed.execute_writes is True
    assert (parsed.expected_pins is not None) == external_pins
