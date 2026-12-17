"""Manual pipeline wrappers; writer execution requires an explicit write flag."""

import codecs
import json
import os
import re
import selectors
import shutil
import signal
import subprocess
import tempfile
import time
from collections import deque
from pathlib import Path

import dagster as dg

from scripts.gold.build_dim_geography import TABLE as GEOGRAPHY_TABLE
from scripts.gold.build_dim_geography import parse_timestamp
from travel_intelligence.gold.tripadvisor_mvp import (
    REQUIRED_SILVER_SNAPSHOTS,
    gold_build_id,
)
from travel_intelligence.ingestion.bronze_read import (
    BronzeConsistencyError,
    BronzeObjectPin,
)
from travel_intelligence.ingestion.import_snapshot import (
    IMPORT_SOURCES,
    prepare_import_batches,
)
from travel_intelligence.ingestion.tiktok_reviewed import ReviewedTikTokBatch


PIN_CONFIG = dg.Field(
    [
        {
            "manifest_key": str,
            "manifest_sha256": str,
            "parquet_key": str,
            "parquet_sha256": str,
            "parquet_keys": dg.Field([str], default_value=[]),
            "parquet_sha256s": dg.Field([str], default_value=[]),
        }
    ],
    default_value=[],
)

load_region_province = dg.define_asset_job(
    "load_region_province",
    selection=dg.AssetSelection.assets(
        dg.AssetKey(["iceberg", "gold_v2", "region"]),
        dg.AssetKey(["iceberg", "gold_v2", "province"]),
    ),
    executor_def=dg.in_process_executor,
    tags={"dagster/max_retries": "0"},
)

load_destination = dg.define_asset_job(
    "load_destination",
    description=(
        "Nạp destination.csv theo destination_id; kiểm tra province_id "
        "trong bảng province đã materialize trước đó."
    ),
    selection=dg.AssetSelection.assets(dg.AssetKey(["iceberg", "gold_v2", "destination"])),
    executor_def=dg.in_process_executor,
    tags={"dagster/max_retries": "0"},
)


def _pin_from_config(item: dict) -> BronzeObjectPin:
    return BronzeObjectPin(
        manifest_key=item["manifest_key"],
        manifest_sha256=item["manifest_sha256"],
        parquet_key=item["parquet_key"],
        parquet_sha256=item["parquet_sha256"],
        parquet_keys=item.get("parquet_keys") or [],
        parquet_sha256s=item.get("parquet_sha256s") or [],
    )


def resolve_gold_config(config):
    """Explicit pins stay supported; omitted pins are resolved once from catalog."""
    build, pins = config.get("silver_build_id"), config.get("snapshots")
    if bool(build) != bool(pins):
        raise ValueError("Supply both Silver build and snapshot map, or omit both")
    if not pins:
        from travel_intelligence.api.config import ApiSettings
        from travel_intelligence.api.database import TrinoDatabase
        from travel_intelligence.gold.inputs import resolve_silver_inputs

        build, pins = resolve_silver_inputs(TrinoDatabase(ApiSettings.from_env()))
    return {**config, "silver_build_id": build, "snapshots": pins}


def gold_plan_command(snapshots: dict, silver_build_id: str) -> list[str]:
    if not silver_build_id.strip():
        raise ValueError("silver_build_id is required")
    # Reuse standalone input contract, reject partial maps before any process.
    gold_build_id(snapshots, silver_build_id)
    if any(isinstance(pin, bool) for pin in snapshots.values()):
        raise ValueError("snapshot pins must be integer IDs")
    submit = shutil.which("spark-submit")
    if not submit:
        raise RuntimeError(
            "Gold PLAN requires the existing Spark runtime: spark-submit unavailable"
        )
    planner = (
        Path(__file__).resolve().parents[2]
        / "scripts/gold/plan_tripadvisor_gold_mvp.py"
    )
    if not planner.is_file():
        raise RuntimeError("Standalone read-only Gold planner is unavailable")
    # This entrypoint has no write mode or write flag. No arbitrary command/args.
    return [
        submit,
        str(planner),
        f"--silver-build-id={silver_build_id}",
        *[f"--snapshot={name}={snapshots[name]}" for name in sorted(snapshots)],
    ]


def _safe_spark_log(text: str) -> str:
    for name, value in os.environ.items():
        if len(value) >= 4 and any(
            k in name.upper() for k in ("PASSWORD", "SECRET", "TOKEN", "API_KEY")
        ):
            text = text.replace(value, "<redacted>")
    return re.sub(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s]+", "<url>", text)


def _run_gold_plan(context, command: list[str], timeout: int):
    """Stream supported Spark CLI logs; clean its process group on every exit.

    Remote executors remain under the existing Spark driver's lifecycle; driver
    termination disconnects the application. No Docker/remote execution bridge.
    """
    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    summaries = []
    diagnostics = deque(maxlen=40)
    deadline = time.monotonic() + timeout
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    pending = ""

    def emit(line):
        safe = _safe_spark_log(line)
        diagnostics.append(safe)
        context.log.info("Spark | %s", safe)
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            return
        if isinstance(parsed, dict) and (
            "row_counts" in parsed
            or parsed.get("table") == GEOGRAPHY_TABLE
            or {"counts", "plan", "writes_authorized"} <= parsed.keys()
            or {"snapshot_ids", "state"} <= parsed.keys()
            or {"index_generation", "identity", "published"} <= parsed.keys()
        ):
            summaries.append(line)

    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while selector.get_map():
                if time.monotonic() >= deadline:
                    raise subprocess.TimeoutExpired(command, timeout)
                for key, _ in selector.select(timeout=0.2):
                    data = os.read(key.fileobj.fileno(), 65536)
                    if not data:
                        selector.unregister(key.fileobj)
                        pending += decoder.decode(b"", final=True)
                        break
                    pending += decoder.decode(data)
                    while "\n" in pending:
                        line, pending = pending.split("\n", 1)
                        emit(line)
                    if len(pending) > 65536:
                        emit(pending[:65536])
                        pending = pending[65536:]
            if pending:
                emit(pending)
        code = process.wait(timeout=max(0.1, deadline - time.monotonic()))
        return subprocess.CompletedProcess(
            command, code, "\n".join(summaries), "\n".join(diagnostics)[-4000:]
        )
    finally:
        # Dagster cancellation raises an interruption in the worker. A new
        # session lets us terminate spark-submit, JVM and Python descendants.
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        process.stdout.close()


@dg.op(
    config_schema={
        "silver_build_id": dg.Field(str, default_value=""),
        "snapshots": dg.Field(
            {name: int for name in sorted(REQUIRED_SILVER_SNAPSHOTS)},
            is_required=False,
        ),
        "mode": dg.Field(
            dg.Enum("ReadOnlyGoldMode", [dg.EnumValue("PLAN")]), default_value="PLAN"
        ),
        "timeout_seconds": dg.Field(int, default_value=1800),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def gold_planning(context):
    config = context.op_config
    timeout = config["timeout_seconds"]
    if not 1 <= timeout <= 7200:
        raise dg.Failure("timeout_seconds must be between 1 and 7200")
    try:
        config = resolve_gold_config(config)
        command = gold_plan_command(config["snapshots"], config["silver_build_id"])
    except (ValueError, RuntimeError) as exc:
        raise dg.Failure(str(exc)) from None
    try:
        completed = _run_gold_plan(context, command, timeout)
    except subprocess.TimeoutExpired:
        raise dg.Failure("Gold PLAN timed out; no write mode was enabled") from None
    except OSError as exc:
        raise dg.Failure(f"Gold PLAN could not start ({type(exc).__name__})") from None
    diagnostics = completed.stderr
    if completed.returncode:
        raise dg.Failure(
            f"Standalone Gold PLAN exited {completed.returncode}; "
            "check Spark/catalog prerequisites",
            metadata={"exit_code": completed.returncode, "diagnostics": diagnostics},
        )
    summaries = []
    for line in completed.stdout.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "row_counts" in value:
            summaries.append(value)
    if len(summaries) != 1 or summaries[0].get("writes_authorized") is not False:
        raise dg.Failure("Gold PLAN returned no unique read-only summary")
    summary = summaries[0]
    context.add_output_metadata(
        {
            "plan": dg.MetadataValue.json(summary),
            "exit_code": completed.returncode,
            "mode": "PLAN",
            "diagnostics": diagnostics,
        }
    )
    context.log.info("Gold PLAN validated row counts: %s", summary["row_counts"])
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.1-read-only"})
def plan_gold():
    gold_planning()


def geography_command(config: dict) -> list[str]:
    if config["target_table"] != GEOGRAPHY_TABLE:
        raise ValueError(f"builder supports only {GEOGRAPHY_TABLE}")
    parse_timestamp(config["effective_at"])
    if not config["taxonomy"].strip():
        raise ValueError("taxonomy path is required")
    root = Path(__file__).resolve().parents[2]
    path = Path(config["taxonomy"])
    path = (root / path).resolve() if not path.is_absolute() else path.resolve()
    if not path.is_file():
        raise ValueError("taxonomy file is unavailable")
    if not config["execute_writes"] and not config.get("preflight_only", False):
        return []  # Validated inputs only; no Spark dependency or submission.
    script = root / "scripts/gold/build_dim_geography.py"
    submit = shutil.which("spark-submit")
    if not submit or not script.is_file():
        raise RuntimeError("Geography builder or Spark submit runtime unavailable")
    return [
        submit,
        str(script),
        f"--taxonomy={path}",
        f"--effective-at={config['effective_at']}",
        *(["--execute-writes"] if config["execute_writes"] else []),
    ]


@dg.op(
    config_schema={
        "target_table": str,
        "taxonomy": str,
        "effective_at": str,
        "preflight_only": dg.Field(bool, default_value=False),
        "execute_writes": dg.Field(bool, default_value=False),
        "timeout_seconds": dg.Field(int, default_value=1800),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def geography_building(context):
    config = context.op_config
    if config["execute_writes"] and config["preflight_only"]:
        raise dg.Failure("Cannot combine write execution and read-only preflight")
    if not 1 <= config["timeout_seconds"] <= 7200:
        raise dg.Failure("timeout_seconds must be between 1 and 7200")
    try:
        command = geography_command(config)
    except (ValueError, RuntimeError, OSError) as exc:
        raise dg.Failure(
            f"Invalid geography input: {type(exc).__name__}; {exc}"
        ) from None
    if not config["execute_writes"] and not config["preflight_only"]:
        summary = {
            "table": GEOGRAPHY_TABLE,
            "status": "DRY_RUN",
            "writes_authorized": False,
            "spark_submitted": False,
            "scope": "Target/path/UTC checks only; YAML/SCD2 need preflight_only=true",
        }
        context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
        context.log.info(
            "DRY_RUN: target/path/UTC valid; no Spark or YAML/SCD2 planning"
        )
        return summary
    try:
        completed = _run_gold_plan(context, command, config["timeout_seconds"])
    except subprocess.TimeoutExpired:
        raise dg.Failure(
            "Geography builder timed out; inspect builder logs before rerun"
        ) from None
    except OSError as exc:
        raise dg.Failure(
            f"Geography builder could not start ({type(exc).__name__})"
        ) from None
    if completed.returncode:
        raise dg.Failure(
            f"Geography builder exited {completed.returncode}; "
            "inspect state before rerun",
            metadata={
                "exit_code": completed.returncode,
                "diagnostics": completed.stderr,
            },
        )
    summaries = []
    for line in completed.stdout.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and value.get("table") == GEOGRAPHY_TABLE:
            summaries.append(value)
    if len(summaries) != 1:
        raise dg.Failure("Geography builder returned no unique target summary")
    summary = summaries[0]
    if (
        summary.get("writes_authorized") is not config["execute_writes"]
        or summary.get("status") not in {"INITIAL", "SCD2_CHANGE", "SKIP_IDENTICAL"}
        or (config["execute_writes"] and summary.get("state") != "VERIFIED")
        or (not config["execute_writes"] and summary.get("state") is not None)
    ):
        raise dg.Failure("Geography builder returned an inconsistent completion state")
    if config["preflight_only"]:
        snapshot = summary.get("current_snapshot_id")
        if summary.get("status") != "INITIAL" and (
            isinstance(snapshot, bool) or not isinstance(snapshot, int) or snapshot <= 0
        ):
            raise dg.Failure("Geography preflight has no readable main snapshot")
        summary = {**summary, "spark_submitted": True, "scope": "READ_ONLY_PREFLIGHT"}
    # Standalone builder owns commits/verification. No fake materialization,
    # including on an authorized SKIP_IDENTICAL run (no new data written).
    context.add_output_metadata(
        {"summary": dg.MetadataValue.json(summary), "exit_code": completed.returncode}
    )
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.2-geography"})
def build_dim_geography():
    geography_building()


def _multisource_inputs(manifest_keys: list[str], expected_pins=None):
    # Lazy import: reuse the standalone acceptance/assembly contract without
    # calling its main(), build_spark(), or any writer.
    from orchestration.dagster.resources import GetOnlyObjectStore
    from scripts.silver import load_multisource_v2 as loader

    client = loader.Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=loader._required("MINIO_ROOT_USER"),
        secret_key=loader._required("MINIO_ROOT_PASSWORD"),
        secure=False,
    )
    store = GetOnlyObjectStore(client, os.getenv("MINIO_BUCKET", "travel-lakehouse"))
    pins = loader._input_pins(store, manifest_keys, expected_pins)
    return loader.prepare(store, manifest_keys, expected_pins=pins), pins


def _prepare_multisource(manifest_keys: list[str]):
    return _multisource_inputs(manifest_keys)[0]


def multisource_command(
    manifest_keys: list[str], expected_pins: str, *, write=False
) -> list[str]:
    submit = shutil.which("spark-submit")
    script = (
        Path(__file__).resolve().parents[2] / "scripts/silver/load_multisource_v2.py"
    )
    if not submit or not script.is_file():
        raise RuntimeError("Multi-source loader or Spark submit runtime unavailable")
    return [
        submit,
        str(script),
        *[f"--manifest-key={k}" for k in sorted(manifest_keys)],
        f"--expected-pins={expected_pins}",
        *(["--execute-writes"] if write else []),
    ]


@dg.op(
    config_schema={
        "manifest_keys": [str],
        "preflight_only": dg.Field(bool, default_value=False),
        "expected_pins": PIN_CONFIG,
        "execute_writes": dg.Field(bool, default_value=False),
        "timeout_seconds": dg.Field(int, default_value=1800),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def multisource_loading(context):
    config = context.op_config
    if config["execute_writes"] and config["preflight_only"]:
        raise dg.Failure("Cannot combine write execution and read-only preflight")
    if config["execute_writes"] and len(config["expected_pins"]) != 3:
        raise dg.Failure("Approved expected pins are required for production execution")
    keys = config["manifest_keys"]
    if len(keys) != 3 or len(set(keys)) != 3 or any(not k.strip() for k in keys):
        raise dg.Failure("Supply exactly three distinct nonempty manifest keys")
    if not 1 <= config["timeout_seconds"] <= 7200:
        raise dg.Failure("timeout_seconds must be between 1 and 7200")
    try:
        if config["preflight_only"] or config["execute_writes"]:
            expected = (
                tuple(_pin_from_config(p) for p in config["expected_pins"]) or None
            )
            assembly, pins = _multisource_inputs(keys, expected)
        else:
            assembly = _prepare_multisource(keys)
    except Exception as exc:
        reason = (
            _safe_spark_log(str(exc))
            if isinstance(exc, (ValueError, RuntimeError, BronzeConsistencyError))
            else "check explicit manifests and object-store dependencies"
        )
        raise dg.Failure(
            f"Multi-source Bronze preflight failed ({type(exc).__name__}): {reason}"
        ) from None
    if not config["execute_writes"] and not config["preflight_only"]:
        summary = {
            "status": "DRY_RUN",
            "spark_submitted": False,
            "writes_authorized": False,
            "target_namespace": "travel.silver_v2",
            "scope": "Bronze acceptance/assembly only; no Iceberg target checks",
            "row_counts": dict(assembly.row_counts),
            "batches": [
                {"source_id": source, "batch_id": batch}
                for source, batch in sorted(
                    {
                        (r["source_id"], r["batch_id"])
                        for r in assembly.source_record_rows
                    }
                )
            ],
        }
        context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
        context.log.info(
            "DRY_RUN: accepted Bronze batches; no Spark submission or writes"
        )
        return summary
    try:
        with tempfile.TemporaryDirectory(prefix="silver-input-pins-") as directory:
            pin_path = Path(directory) / "pins.json"
            pin_path.write_text(json.dumps([vars(p) for p in pins], sort_keys=True))
            pin_path.chmod(0o600)
            command = multisource_command(
                keys, str(pin_path), write=config["execute_writes"]
            )
            completed = _run_gold_plan(context, command, config["timeout_seconds"])
    except subprocess.TimeoutExpired:
        raise dg.Failure(
            "Multi-source loader timed out; inspect state before rerun"
        ) from None
    except (OSError, RuntimeError) as exc:
        raise dg.Failure(
            f"Multi-source submission failed: {type(exc).__name__}"
        ) from None
    return _multisource_completion(
        context, completed, assembly, pins, write=config["execute_writes"]
    )


def _multisource_completion(context, completed, assembly, pins, *, write):
    summaries = []
    for line in completed.stdout.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if (
            isinstance(value, dict)
            and {"counts", "plan", "writes_authorized"} <= value.keys()
        ):
            summaries.append(value)
    incomplete = len(summaries) == 1 and summaries[0].get("state") in {
        "PARTIAL",
        "UNVERIFIED",
        "COMMIT_UNKNOWN",
        "PRE_WRITE_FAILED",
    }
    if completed.returncode or incomplete:
        metadata = {"exit_code": completed.returncode, "diagnostics": completed.stderr}
        # Preserve native incomplete states/confirmed IDs, never infer no commit.
        metadata["completion"] = dg.MetadataValue.json(
            summaries[-1]
            if summaries
            else {
                "state": "COMMIT_UNKNOWN",
                "verification_state": "UNVERIFIED",
                "snapshot_ids": None,
            }
        )
        raise dg.Failure(
            f"Multi-source loader exited {completed.returncode}", metadata=metadata
        )
    if len(summaries) != 1:
        raise dg.Failure("Multi-source loader returned no unique completion summary")
    summary = summaries[0]
    if (
        summary.get("writes_authorized") is not write
        or summary.get("counts") != dict(assembly.row_counts)
        or summary.get("build_id") != assembly.build_id
        or summary.get("payload_hashes") != dict(assembly.payload_hashes)
        or summary.get("bronze_pins") != [vars(p) for p in pins]
    ):
        raise dg.Failure("Multi-source result/input identity mismatch")
    expected_targets = set(assembly.row_counts) - {"vexere_offer"}
    if set(summary.get("plan", {})) != expected_targets:
        raise dg.Failure("Missing authoritative per-table operation plan")
    if write and (
        summary.get("state") != "COMMITTED_VERIFIED"
        or summary.get("protected_snapshots_unchanged") is not True
    ):
        raise dg.Failure("Multi-source loader did not verify its committed result")
    if not write and summary.get("state") != "READ_ONLY_PREFLIGHT":
        raise dg.Failure("Multi-source preflight returned an incomplete state")
    snapshots = summary.get("snapshot_ids", {})
    if set(snapshots) != expected_targets or any(
        isinstance(v, bool) or not isinstance(v, int) or v <= 0
        for v in snapshots.values()
    ):
        raise dg.Failure("Missing authoritative target snapshot IDs")
    if write or summary.get("preflight_verification") == "EXISTING_DATA_VERIFIED":
        for table, pin in snapshots.items():
            sv = summary.get("spark", {}).get(table, {})
            tv = summary.get("trino", {}).get(table, {})
            if (
                sv.get("snapshot_id") != pin
                or tv.get("snapshot_id") != pin
                or sv.get("candidate_rows") != assembly.row_counts[table]
                or sv.get("payload_hash") != assembly.payload_hashes[table]
                or sv.get("total_rows") != tv.get("rows")
            ):
                raise dg.Failure(
                    f"Authoritative verification binding mismatch: {table}"
                )
    summary = {**summary, "spark_submitted": True}
    context.add_output_metadata(
        {"summary": dg.MetadataValue.json(summary), "exit_code": completed.returncode}
    )
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.3-multisource"})
def load_multisource_silver_v2():
    multisource_loading()


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.1-read-only"})
def plan_tripadvisor_gold():
    """Architecture's canonical PLAN name; plan_gold remains compatible."""
    gold_planning()


def gold_builder_command(config: dict) -> list[str]:
    """Pass the existing builder CLI through the verified Spark submit client."""
    if config["mode"] not in {"INITIAL", "RESUME"}:
        raise ValueError("Only standalone INITIAL/RESUME is supported")
    command = gold_plan_command(config["snapshots"], config["silver_build_id"])
    builder = (
        Path(__file__).resolve().parents[2] / "scripts/gold/build_tripadvisor_gold.py"
    )
    if not builder.is_file():
        raise RuntimeError("Standalone Gold builder is unavailable")
    command[1] = str(builder)
    return [
        command[0],
        command[1],
        f"--mode={config['mode']}",
        *command[2:],
        *(["--execute-writes"] if config["execute_writes"] else []),
    ]


@dg.op(
    config_schema={
        "silver_build_id": dg.Field(str, default_value=""),
        "snapshots": dg.Field(
            {name: int for name in sorted(REQUIRED_SILVER_SNAPSHOTS)},
            is_required=False,
        ),
        "mode": dg.Enum(
            "GoldBuilderMode", [dg.EnumValue("INITIAL"), dg.EnumValue("RESUME")]
        ),
        "execute_writes": dg.Field(bool, default_value=False),
        "timeout_seconds": dg.Field(int, default_value=1800),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def tripadvisor_gold_building(context):
    config = context.op_config
    if config["execute_writes"] and config["mode"] != "RESUME":
        raise dg.Failure("BLOCKED: INITIAL production integration remains unverified")
    if not 1 <= config["timeout_seconds"] <= 7200:
        raise dg.Failure("timeout_seconds must be between 1 and 7200")
    try:
        config = resolve_gold_config(config)
        command = gold_builder_command(config)
        completed = _run_gold_plan(context, command, config["timeout_seconds"])
    except subprocess.TimeoutExpired:
        raise dg.Failure(
            "Gold builder timed out; inspect actual snapshots before manual rerun",
            metadata={
                "completion": dg.MetadataValue.json(
                    {
                        "state": "COMMIT_UNKNOWN"
                        if config["execute_writes"]
                        else "UNVERIFIED",
                        "snapshot_ids": None,
                    }
                )
            },
        ) from None
    except (ValueError, RuntimeError, OSError) as exc:
        raise dg.Failure(
            f"Gold builder invocation failed: {_safe_spark_log(str(exc))}",
            metadata={
                "completion": dg.MetadataValue.json(
                    {
                        "state": "COMMIT_UNKNOWN"
                        if config["execute_writes"]
                        else "UNVERIFIED",
                        "snapshot_ids": None,
                    }
                )
            },
        ) from None
    reports = []
    for line in completed.stdout.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            reports.append(value)
    if completed.returncode or any(
        r.get("state")
        in {"PARTIAL", "UNVERIFIED", "COMMIT_UNKNOWN", "PRE_WRITE_FAILED"}
        for r in reports
    ):
        native = (
            reports[-1]
            if reports
            else {
                "state": "COMMIT_UNKNOWN" if config["execute_writes"] else "UNVERIFIED",
                "snapshot_ids": None,
            }
        )
        raise dg.Failure(
            f"Standalone Gold exited {completed.returncode}",
            metadata={
                "exit_code": completed.returncode,
                "diagnostics": completed.stderr,
                "completion": dg.MetadataValue.json(native),
            },
        )
    if len(reports) != 1:
        raise dg.Failure(
            "Gold builder returned no unique completion report",
            metadata={
                "reports": dg.MetadataValue.json(reports),
                "state": "COMMIT_UNKNOWN" if config["execute_writes"] else "UNVERIFIED",
                "verification_state": "UNVERIFIED",
            },
        )
    summary = reports[0]
    failure_metadata = {
        "completion": dg.MetadataValue.json(summary),
        "verification_state": "UNVERIFIED",
        "exit_code": completed.returncode,
    }
    if (
        summary.get("writes_authorized") is not config["execute_writes"]
        or summary.get("mode") != config["mode"]
        or summary.get("silver_build_id") != config["silver_build_id"]
        or summary.get("silver_snapshots") != config["snapshots"]
        or summary.get("gold_build_id")
        != gold_build_id(config["snapshots"], config["silver_build_id"])
        or set(summary.get("target_state", {}))
        != {"dim_place", "fact_place_overview", "fact_place_aspect"}
        or (config["execute_writes"] and summary.get("state") != "VERIFIED")
        or (not config["execute_writes"] and summary.get("state") is not None)
    ):
        raise dg.Failure(
            "Standalone Gold result/input binding mismatch", metadata=failure_metadata
        )
    if config["execute_writes"]:
        snapshots = summary.get("snapshot_ids", {})
        tables = {"dim_place", "fact_place_overview", "fact_place_aspect"}
        if set(snapshots) != tables or any(
            isinstance(v, bool) or not isinstance(v, int) or v <= 0
            for v in snapshots.values()
        ):
            raise dg.Failure(
                "Gold VERIFIED completion lacks exact snapshot evidence",
                metadata=failure_metadata,
            )
        if (
            set(summary.get("row_counts", {})) != tables
            or set(summary.get("payload_hashes", {})) != tables
        ):
            raise dg.Failure(
                "Gold completion lacks native counts/hashes", metadata=failure_metadata
            )
        committed = summary.get("committed_snapshot_ids")
        if not isinstance(committed, dict) or any(
            table not in snapshots or snapshots[table] != pin
            for table, pin in committed.items()
        ):
            raise dg.Failure(
                "Gold committed snapshot evidence is inconsistent",
                metadata=failure_metadata,
            )
    context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.7-gold"})
def build_tripadvisor_gold():
    tripadvisor_gold_building()


@dg.op(
    required_resource_keys={"observer"},
    config_schema={
        "silver_manifest": dg.Field(str, default_value=""),
        "silver_build_id": dg.Field(str, default_value=""),
        "snapshots": dg.Field(
            {
                name: int
                for name in ("review", "review_sentiment", "review_aspect_sentiment")
            },
            is_required=False,
        ),
        "execute_writes": dg.Field(bool, default_value=False),
        "timeout_seconds": dg.Field(int, default_value=1800),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def qdrant_index_preflight(context):
    from travel_intelligence.qdrant.silver_v2 import load_silver_manifest

    config = context.op_config
    if config["execute_writes"]:
        raise dg.Failure(
            "BLOCKED: Qdrant writer deployment remains unverified; "
            "persistent writable state and activation-only prerequisites are pending"
        )
    manifest, build, pins = (
        config["silver_manifest"],
        config["silver_build_id"],
        config.get("snapshots"),
    )
    if manifest:
        if build or pins:
            raise dg.Failure("Supply a manifest OR explicit Silver build and pins")
        try:
            build, pins = load_silver_manifest(manifest)
        except (ValueError, OSError) as exc:
            raise dg.Failure(
                f"Invalid Silver manifest: {_safe_spark_log(str(exc))}"
            ) from None
    if not manifest and not build and not pins:
        try:
            resolved = resolve_gold_config({})
            build = resolved["silver_build_id"]
            pins = {
                name: resolved["snapshots"][name]
                for name in ("review", "review_sentiment", "review_aspect_sentiment")
            }
        except Exception as exc:
            raise dg.Failure(
                f"Cannot resolve current Silver inputs: {type(exc).__name__}"
            ) from None
    if (
        not build.strip()
        or not pins
        or any(
            isinstance(v, bool) or not isinstance(v, int) or v <= 0
            for v in pins.values()
        )
    ):
        raise dg.Failure(
            "Required: verified Silver manifest or build and three exact pins"
        )
    if not 1 <= config["timeout_seconds"] <= 7200:
        raise dg.Failure("timeout_seconds must be between 1 and 7200")
    try:
        observed = context.resources.observer.qdrant()
    except Exception as exc:
        raise dg.Failure(
            f"Qdrant/model prerequisite unavailable: {type(exc).__name__}"
        ) from None
    if observed.get("outcome") != "PASS":
        raise dg.Failure(
            "Qdrant/model prerequisite UNKNOWN; provision artifacts explicitly"
        )
    submit = shutil.which("spark-submit")
    script = Path(__file__).resolve().parents[2] / "scripts/qdrant/tripadvisor_index.py"
    if not submit or not script.is_file():
        raise dg.Failure("Existing Spark submit client/indexer unavailable")
    # Explicit pins only; never provision, index or activate in this preflight.
    command = [
        submit,
        str(script),
        "--fail-fast",
        "--silver-manifest=",
        f"--silver-build-id={build}",
        *[f"--{name.replace('_', '-')}-snapshot={pins[name]}" for name in sorted(pins)],
    ]
    try:
        completed = _run_gold_plan(context, command, config["timeout_seconds"])
    except (subprocess.TimeoutExpired, OSError) as exc:
        raise dg.Failure(
            f"Qdrant read-only preflight failed: {type(exc).__name__}"
        ) from None
    if completed.returncode:
        raise dg.Failure(
            "Standalone indexer preflight failed",
            metadata={
                "exit_code": completed.returncode,
                "diagnostics": completed.stderr,
            },
        )
    reports = [json.loads(line) for line in completed.stdout.splitlines()]
    if len(reports) != 1:
        raise dg.Failure("No unique native index preflight report")
    native = reports[0]
    if (
        native.get("published") is not False
        or native.get("silver_build_id") != build
        or native.get("snapshots") != pins
        or native.get("index_generation") != observed.get("generation")
        or native.get("identity") != observed.get("identity")
    ):
        raise dg.Failure(
            "Input/model/ACTIVE generation mismatch; no indexing permitted"
        )
    summary = {
        "native_preflight": native,
        "qdrant_state": observed,
        "writes_authorized": False,
        "index_writes": "BLOCKED_RETRY_CONTRACT",
        "activation": "BLOCKED_NO_STANDALONE_ENTRYPOINT",
    }
    context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.8-read-only"})
def index_qdrant():
    qdrant_index_preflight()


@dg.op(
    config_schema={
        "source": dg.Enum(
            "BronzeImportSource",
            [dg.EnumValue(name) for name in IMPORT_SOURCES],
        ),
        "snapshot": str,
        "raw_snapshot": dg.Field(str, is_required=False),
        "cleaned_snapshot": dg.Field(str, is_required=False),
        "ingest_date": str,
        "execute_writes": dg.Field(bool, default_value=False),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def bronze_importing(context):
    return run_bronze_import(context, context.op_config)


def run_bronze_import(context, config, *, prepared_batches=None, before_publish=None):
    from dataclasses import asdict
    from datetime import date

    from minio import Minio

    from travel_intelligence.ingestion.bronze_read import (
        BronzeSnapshotReader,
        pin_bronze_objects,
    )
    from travel_intelligence.ingestion.bronze_writer import (
        MinioObjectStore,
        publish_bronze,
    )

    try:
        day = date.fromisoformat(config["ingest_date"])
        if day.isoformat() != config["ingest_date"]:
            raise ValueError("ingest_date must be YYYY-MM-DD")
        root = Path("/opt/dagster/inputs").resolve()

        def input_path(field: str) -> Path:
            path = (root / config[field]).resolve()
            source_directory = (
                field == "snapshot"
                and config["source"] in {"booking", "blog"}
                and path.is_dir()
            )
            if not path.is_relative_to(root) or not (path.is_file() or source_directory):
                raise ValueError(f"{field} must be an existing file under the input mount")
            return path

        path = input_path("snapshot")
        raw_path = input_path("raw_snapshot") if "raw_snapshot" in config else None
        cleaned_path = input_path("cleaned_snapshot") if "cleaned_snapshot" in config else None
        batches = prepared_batches if prepared_batches is not None else prepare_import_batches(
            config["source"], path, raw_path=raw_path, cleaned_path=cleaned_path
        )
    except Exception as error:
        raise dg.Failure(
            f"Bronze input validation failed: {_safe_spark_log(str(error))}"
        ) from None
    summary = {
        "source": config["source"],
        "batch_count": len(batches),
        "accepted_records": sum(batch.accepted_records for batch in batches),
        "nested_records": sum(batch.nested_review_count for batch in batches),
        "warning_count": sum(
            len(batch.warnings)
            for batch in batches
            if not isinstance(batch, ReviewedTikTokBatch)
        ),
        "ingest_date": day.isoformat(),
        "writes_authorized": config["execute_writes"],
    }
    if len(batches) == 1:
        batch = batches[0]
        summary.update(
            batch_id=batch.batch_id,
            input_sha256=batch.input_sha256,
            record_type=batch.record_type,
        )
        if isinstance(batch, ReviewedTikTokBatch):
            summary.update(
                keyword_links=batch.association_count,
                relevance_counts=batch.label_counts,
            )
            if batch.cleaned_sha256 is not None:
                summary["cleaned_sha256"] = batch.cleaned_sha256
            else:
                summary.update(
                    raw_sha256=batch.raw_sha256,
                    raw_observations=batch.raw_observation_count,
                )
    if not config["execute_writes"]:
        summary["state"] = "DRY_RUN"
        context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
        return summary
    manifest_key = f"bronze/_manifests/{batches[0].source_id}/{batches[0].batch_id}.json"
    store = None
    completed_batches = []
    try:
        bucket = os.environ.get("BRONZE_BUCKET", "travel-lakehouse")
        client = Minio(
            os.environ["MINIO_ENDPOINT"],
            access_key=os.environ["MINIO_ROOT_USER"],
            secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            secure=False,
        )
        if not client.bucket_exists(bucket):
            raise ValueError("Bronze bucket is not initialized; run bootstrap first")
        store = MinioObjectStore(client, bucket)
        summary["bucket"] = bucket
        reader = BronzeSnapshotReader(
            store, allowed_sources={batch.source_id for batch in batches}
        )
        for batch in batches:
            manifest_key = f"bronze/_manifests/{batch.source_id}/{batch.batch_id}.json"
            if before_publish is not None:
                before_publish()
            publication = publish_bronze(store, batch, ingest_date=day)
            pins = pin_bronze_objects(store, [publication.manifest_key])
            reader.verify(pins)
            if sum(1 for _ in reader.records(pins)) != batch.accepted_records:
                raise ValueError("Post-publication row count mismatch")
            completed_batches.append(
                {
                    "batch_id": batch.batch_id,
                    "input_sha256": batch.input_sha256,
                    "operation": publication.status,
                    "rows_updated": (
                        publication.row_count if publication.status == "published" else 0
                    ),
                    "manifest_key": publication.manifest_key,
                    "parquet_key": publication.parquet_key,
                    "parquet_keys": list(publication.parquet_keys),
                    "object_pins": [asdict(pin) for pin in pins],
                }
            )
        published = sum(batch["operation"] == "published" for batch in completed_batches)
        skipped = len(completed_batches) - published
        summary.update(
            state="VERIFIED",
            published_batches=published,
            skipped_batches=skipped,
            rows_updated=sum(batch["rows_updated"] for batch in completed_batches),
        )
        if len(completed_batches) == 1:
            summary.update(completed_batches[0])
        else:
            summary.update(
                operation=(
                    "published_and_skipped"
                    if published and skipped
                    else completed_batches[0]["operation"]
                ),
                batches=completed_batches,
            )
        if not published:
            context.log.info("Thành công, không có dữ liệu mới được cập nhật")
    except Exception as error:
        observed = None
        try:
            if store is not None:
                observed = store.get(manifest_key) is not None
        except Exception:
            pass
        raise dg.Failure(
            "Bronze publication failed; inspect objects before manual rerun",
            metadata={
                "completion": dg.MetadataValue.json(
                    {
                        **summary,
                        "state": "UNVERIFIED"
                        if observed is not None
                        else "COMMIT_UNKNOWN",
                        "manifest_key": manifest_key,
                        "manifest_observed": observed,
                        "completed_batches": completed_batches,
                        "failure_type": type(error).__name__,
                    }
                )
            },
        ) from None
    context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
    return summary


bronze_ingestion = dg.AssetsDefinition.from_op(
    bronze_importing,
    keys_by_output_name={"result": dg.AssetKey("bronze_ingestion")},
    group_name="bronze",
)

import_bronze = dg.define_asset_job(
    "import_bronze",
    selection=[bronze_ingestion],
    tags={"dagster/max_retries": "0", "scope": "ingestion-bronze"},
)


@dg.op(
    config_schema={
        "manifest_keys": [str],
        "expected_pins": PIN_CONFIG,
        "execute_writes": dg.Field(bool, default_value=False),
        "preflight_only": dg.Field(bool, default_value=False),
        "timeout_seconds": dg.Field(int, default_value=3600),
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def tripadvisor_silver_loading(context):
    from scripts.silver.load_tripadvisor_v2 import assemble

    config = context.op_config
    if config["execute_writes"] and config["preflight_only"]:
        raise dg.Failure("Cannot combine write execution and read-only preflight")
    if not 1 <= config["timeout_seconds"] <= 14400:
        raise dg.Failure("timeout_seconds must be between 1 and 14400")
    expected = tuple(_pin_from_config(pin) for pin in config["expected_pins"]) or None
    _, pins, build = assemble(config["manifest_keys"], expected)
    if not config["execute_writes"] and not config["preflight_only"]:
        summary = {
            "state": "DRY_RUN",
            "spark_submitted": False,
            "build_id": build.manifest.build_id,
            "counts": {t: len(rows) for t, rows in build.rows.tables.items()},
        }
        context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
        return summary
    submit = shutil.which("spark-submit")
    script = (
        Path(__file__).resolve().parents[2] / "scripts/silver/load_tripadvisor_v2.py"
    )
    if not submit or not script.is_file():
        raise dg.Failure("Native Silver loader or Spark submit runtime unavailable")
    with tempfile.TemporaryDirectory(prefix="tripadvisor-bronze-pins-") as directory:
        pin_path = Path(directory) / "pins.json"
        pin_path.write_text(json.dumps([vars(pin) for pin in pins], sort_keys=True))
        pin_path.chmod(0o600)
        command = [
            submit,
            str(script),
            f"--expected-pins={pin_path}",
            *[f"--manifest-key={pin.manifest_key}" for pin in pins],
            *(["--execute-writes"] if config["execute_writes"] else []),
        ]
        completed = _run_gold_plan(context, command, config["timeout_seconds"])
    summaries = [json.loads(line) for line in completed.stdout.splitlines()]
    matching = [
        s for s in summaries if {"counts", "plan", "writes_authorized"} <= s.keys()
    ]
    if len(matching) != 1:
        raise dg.Failure(
            "Native Silver completion unavailable; inspect Spark logs before rerun",
            metadata={"diagnostics": completed.stderr},
        )
    summary = matching[0]
    metadata = {"summary": dg.MetadataValue.json(summary)}
    expected_state = "VERIFIED" if config["execute_writes"] else "PLAN"
    if completed.returncode or summary.get("state") != expected_state:
        raise dg.Failure(
            "Native Silver "
            + str(summary.get("state", "UNVERIFIED"))
            + ": "
            + _safe_spark_log(str(summary.get("error", "inspect completion metadata"))),
            metadata=metadata,
            allow_retries=False,
        )
    if (
        summary.get("build_id") != build.manifest.build_id
        or summary.get("manifest_hash") != build.manifest.manifest_hash
        or summary.get("bronze_pins") != [vars(pin) for pin in pins]
    ):
        raise dg.Failure("Native Silver completion/input mismatch", metadata=metadata)
    context.add_output_metadata(metadata)
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "native-tripadvisor-silver"})
def load_tripadvisor_silver_v2():
    tripadvisor_silver_loading()
