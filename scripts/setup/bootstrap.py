#!/usr/bin/env python3
"""Bootstrap existing Compose/Dagster/v2 schemas; no business data is loaded."""

import argparse
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def compose_args(args):
    result = ["docker", "compose", "--env-file", str(args.env_file)]
    if args.project:
        result += ["--project-name", args.project]
    for path in [
        ROOT / "infra/compose/compose.lakehouse.yaml",
        ROOT / "infra/compose/compose.dagster.yaml",
        *args.compose_file,
    ]:
        result += ["-f", str(path)]
    return result


def run(command, *, capture=False):
    return subprocess.run(
        command,
        cwd=ROOT,
        check=True,
        text=True,
        stdout=subprocess.PIPE if capture else None,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--project", help="Optional isolated Compose project for tests")
    parser.add_argument("--compose-file", type=Path, action="append", default=[])
    parser.add_argument("--execute", action="store_true")
    parser.add_argument(
        "--skip-build",
        action="store_true",
        help="Use already built images; operator verifies freshness",
    )
    args = parser.parse_args()
    compose = compose_args(args)
    # Parse effective config without printing passwords to terminal/logs.
    config = json.loads(
        run(compose + ["config", "--format", "json"], capture=True).stdout
    )
    env = config["services"]["dagster-code"]["environment"]
    required = (
        "DAGSTER_DB_PASSWORD",
        "ICEBERG_DB_USER",
        "ICEBERG_DB_PASSWORD",
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
    )
    for name in required:
        value = env.get(name, "")
        if not value or str(value).startswith("replace-me"):
            raise ValueError(f"Configure a non-placeholder {name} in the env file")
    print(
        "Target:",
        config["name"],
        "| dedicated Dagster metadata + v2 schema only",
        flush=True,
    )
    if not args.execute:
        print(
            "PLAN: build images; start prerequisites; init Dagster DB/home; migrate; "
            "validate all v2 schemas; create missing tables; start Dagster. "
            "No execution without --execute."
        )
        return
    if not args.skip_build:
        run(compose + ["build", "spark", "minio", "minio-bootstrap"])
        run(compose + ["build", "dagster-webserver", "dagster-code"])
    run(
        compose
        + [
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            "180",
            "postgres",
            "minio",
            "qdrant",
            "spark-master",
            "spark-worker",
            "trino",
        ]
    )
    oneoff = compose + ["run", "--rm", "--no-deps"]
    run(
        oneoff
        + [
            "--user",
            "0:0",
            "--entrypoint",
            "python",
            "dagster-code",
            "/opt/dagster/app/init_home.py",
        ]
    )
    run(
        oneoff
        + [
            "--entrypoint",
            "python",
            "dagster-code",
            "/opt/dagster/app/init_metadata.py",
            "--execute",
        ]
    )
    run(oneoff + ["--entrypoint", "dagster", "dagster-code", "instance", "migrate"])
    script = "/opt/dagster/app/scripts/setup/iceberg_tables.py"
    # Preflight all schemas before any Iceberg namespace/table creation.
    for flags in ([], ["--execute"]):
        run(
            oneoff
            + [
                "--name",
                f"{config['name']}-bootstrap-spark",
                "-e",
                f"SPARK_DRIVER_HOST={config['name']}-bootstrap-spark",
                "--entrypoint",
                "/opt/spark/bin/spark-submit",
                "dagster-code",
                script,
                *flags,
            ]
        )
    run(
        compose
        + [
            "up",
            "-d",
            "--no-deps",
            "--wait",
            "--wait-timeout",
            "180",
            "dagster-code",
            "dagster-webserver",
            "dagster-daemon",
        ]
    )
    print(
        "Bootstrap complete. No ingestion, inference, indexing or activation executed."
    )


if __name__ == "__main__":
    main()
