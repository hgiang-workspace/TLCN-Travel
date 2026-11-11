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


@dg.op(
    required_resource_keys={"observer"},
    config_schema={
        "pins": [
            {
                "manifest_key": str,
                "manifest_sha256": str,
                "parquet_key": str,
                "parquet_sha256": str,
            }
        ]
    },
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def bronze_validation(context):
    pins = tuple(BronzeObjectPin(**item) for item in context.op_config["pins"])
    try:
        summary = context.resources.observer.validate_bronze(pins)
    except Exception as exc:
        # Preserve a safe contract reason, not credentials, raw source text or SQL.
        reason = (
            str(exc)
            if isinstance(exc, BronzeConsistencyError)
            else "check supplied pins, source contract and object-store connectivity"
        )
        raise dg.Failure(
            f"Bronze validation failed ({type(exc).__name__}): {reason}"
        ) from None
    context.add_output_metadata({"validation": dg.MetadataValue.json(summary)})
    context.log.info(
        "Bronze validation PASS: %s objects, %s rows",
        summary["objects_verified"],
        summary["rows_verified"],
    )
    return summary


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
        "silver_build_id": str,
        "snapshots": {name: int for name in sorted(REQUIRED_SILVER_SNAPSHOTS)},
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
def validate_bronze():
    bronze_validation()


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
        "expected_pins": dg.Field(
            [
                {
                    "manifest_key": str,
                    "manifest_sha256": str,
                    "parquet_key": str,
                    "parquet_sha256": str,
                }
            ],
            default_value=[],
        ),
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
                tuple(BronzeObjectPin(**p) for p in config["expected_pins"]) or None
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
    if set(summary.get("plan", {})) != set(assembly.row_counts):
        raise dg.Failure("Missing authoritative per-table operation plan")
    if write and (
        summary.get("state") != "COMMITTED_VERIFIED"
        or summary.get("protected_snapshots_unchanged") is not True
    ):
        raise dg.Failure("Multi-source loader did not verify its committed result")
    if not write and summary.get("state") != "READ_ONLY_PREFLIGHT":
        raise dg.Failure("Multi-source preflight returned an incomplete state")
    snapshots = summary.get("snapshot_ids", {})
    if set(snapshots) != set(assembly.row_counts) or any(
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
        raise ValueError("Only standalone INITIAL/RESUME preflight is supported")
    command = gold_plan_command(config["snapshots"], config["silver_build_id"])
    builder = (
        Path(__file__).resolve().parents[2] / "scripts/gold/build_tripadvisor_gold.py"
    )
    if not builder.is_file():
        raise RuntimeError("Standalone Gold builder is unavailable")
    command[1] = str(builder)
    return [command[0], command[1], f"--mode={config['mode']}", *command[2:]]


@dg.op(
    config_schema={
        "silver_build_id": str,
        "snapshots": {name: int for name in sorted(REQUIRED_SILVER_SNAPSHOTS)},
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
    if config["execute_writes"]:
        raise dg.Failure(
            "BLOCKED INITIAL/RESUME: standalone commit-before-ID failure reporting "
            "is incomplete; RESUME also lacks a current-snapshot recovery contract. "
            "Use execute_writes=false; approval alone does not fix these gaps."
        )
    if not 1 <= config["timeout_seconds"] <= 7200:
        raise dg.Failure("timeout_seconds must be between 1 and 7200")
    try:
        command = gold_builder_command(config)
        completed = _run_gold_plan(context, command, config["timeout_seconds"])
    except subprocess.TimeoutExpired:
        raise dg.Failure(
            "Gold builder preflight timed out; no writes authorized"
        ) from None
    except (ValueError, RuntimeError, OSError) as exc:
        raise dg.Failure(
            f"Gold builder preflight failed: {_safe_spark_log(str(exc))}"
        ) from None
    reports = []
    for line in completed.stdout.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            reports.append(value)
    if completed.returncode or any(r.get("state") == "PARTIAL" for r in reports):
        native = (
            reports[-1] if reports else {"state": "UNVERIFIED", "snapshot_ids": None}
        )
        raise dg.Failure(
            f"Standalone Gold preflight exited {completed.returncode}",
            metadata={
                "exit_code": completed.returncode,
                "diagnostics": completed.stderr,
                "completion": dg.MetadataValue.json(native),
            },
        )
    if len(reports) != 1:
        raise dg.Failure("Gold builder returned no unique preflight report")
    summary = reports[0]
    if (
        summary.get("writes_authorized") is not False
        or summary.get("mode") != config["mode"]
        or summary.get("silver_build_id") != config["silver_build_id"]
        or summary.get("silver_snapshots") != config["snapshots"]
        or summary.get("gold_build_id")
        != gold_build_id(config["snapshots"], config["silver_build_id"])
        or set(summary.get("target_state", {}))
        != {"dim_place", "fact_place_overview", "fact_place_aspect"}
        or summary.get("state") is not None
    ):
        raise dg.Failure("Standalone Gold preflight/input binding mismatch")
    context.add_output_metadata({"summary": dg.MetadataValue.json(summary)})
    return summary


@dg.job(tags={"dagster/max_retries": "0", "scope": "m2.7-gold-preflight"})
def build_tripadvisor_gold():
    tripadvisor_gold_building()
