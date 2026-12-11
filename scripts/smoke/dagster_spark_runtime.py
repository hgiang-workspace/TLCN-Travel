#!/usr/bin/env python3
"""Read-only submit-client/executor/catalog smoke; never execute ETL or DDL."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


def main():
    from scripts.smoke.spark_iceberg_smoke import build_spark
    from scripts.smoke.spark_python_runtime_preflight import require_python

    require_python()
    spark = build_spark()
    try:
        worker_versions = (
            spark.sparkContext.parallelize([0], 1)
            .map(lambda _: tuple(sys.version_info[:3]))
            .collect()
        )
        for version in worker_versions:
            require_python(version)
        namespaces = sorted(
            row.namespace for row in spark.sql("SHOW NAMESPACES IN travel").collect()
        )
        print(
            json.dumps(
                {
                    "spark_version": spark.version,
                    "driver_python": list(sys.version_info[:3]),
                    "executor_python": worker_versions,
                    "catalog_namespaces": namespaces,
                    "writes_authorized": False,
                },
                sort_keys=True,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
