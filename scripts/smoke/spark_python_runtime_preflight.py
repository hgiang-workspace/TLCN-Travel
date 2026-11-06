#!/usr/bin/env python3
"""Fail-closed Python compatibility preflight for the Phase 3C Spark image."""

from __future__ import annotations

import argparse
import json
import os
import runpy
import sys
from enum import StrEnum
from pathlib import Path
from typing import Any

MINIMUM_PYTHON = (3, 11)


def require_python(version_info: tuple[int, ...] | None = None) -> None:
    """Reject runtimes that cannot import the Phase 3 candidate writer."""
    actual = version_info or tuple(sys.version_info)
    if actual[:2] < MINIMUM_PYTHON:
        found = ".".join(str(part) for part in actual[:3])
        raise RuntimeError(
            f"Phase 3C requires Python >=3.11; current runtime is {found}"
        )


def _project_root() -> Path:
    configured = os.environ.get("TRAVEL_INTELLIGENCE_PROJECT_ROOT")
    if configured:
        return Path(configured).resolve()
    local_root = Path(__file__).resolve().parents[2]
    return local_root if (local_root / "src").is_dir() else Path("/workspace")


def _import_contracts(project_root: Path) -> None:
    source_root = str(project_root / "src")
    if source_root not in sys.path:
        sys.path.insert(0, source_root)
    from travel_intelligence.silver import candidate_writer  # noqa: F401

    runner = project_root / "scripts/smoke/phase3c_candidate_snapshot_smoke.py"
    if not runner.is_file():
        raise FileNotFoundError(f"Phase 3C runner is missing: {runner}")
    runpy.run_path(str(runner), run_name="phase3c_runtime_preflight")


def _spark_worker_probe() -> dict[str, Any]:
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("phase3c-python-runtime-preflight")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        worker = spark.sparkContext.parallelize(range(2), 2).map(
            lambda _: {
                "version": list(sys.version_info[:3]),
                "executable": sys.executable,
            }
        ).collect()
        expected = os.environ.get("PYSPARK_PYTHON")
        for item in worker:
            require_python(tuple(item["version"]))
            actual_executable = Path(item["executable"]).resolve()
            if expected and actual_executable != Path(expected).resolve():
                raise RuntimeError(
                    "Spark worker Python does not match PYSPARK_PYTHON: "
                    f"{item['executable']} != {expected}"
                )
        return {"spark_version": spark.version, "workers": worker}
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spark-local", action="store_true")
    args = parser.parse_args()
    require_python()
    root = _project_root()
    _import_contracts(root)
    result: dict[str, Any] = {
        "driver_python": sys.executable,
        "driver_version": list(sys.version_info[:3]),
        "phase3c_imports": "ok",
        "project_root": str(root),
        "strenum": StrEnum.__name__,
    }
    if args.spark_local:
        result["spark"] = _spark_worker_probe()
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
