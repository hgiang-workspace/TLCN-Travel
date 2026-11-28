"""Provision the approved three-table Gold MVP schema on an empty namespace."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.gold.deploy_tripadvisor_gold_mvp import TABLES, _statements
from scripts.smoke.spark_iceberg_smoke import build_spark


def main() -> None:
    spark = build_spark()
    try:
        namespaces = {
            row.namespace for row in spark.sql("SHOW NAMESPACES IN travel").collect()
        }
        if "gold_v2" in namespaces:
            raise RuntimeError("gold_v2 already exists; inspect before provisioning")
        for statement in _statements():
            spark.sql(statement)
        observed = {
            row.tableName
            for row in spark.sql("SHOW TABLES IN travel.gold_v2").collect()
        }
        if observed != set(TABLES):
            raise RuntimeError("Gold MVP target table set mismatch")
        print("Gold MVP schema provisioned: three empty tables")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
