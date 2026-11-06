import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.gold.deploy_tripadvisor_gold_mvp import _statements


def test_reviewed_gold_ddl_contains_only_namespace_and_three_tables():
    statements = _statements()
    assert len(statements) == 4
    assert statements[0].startswith("CREATE NAMESPACE")
    assert ["dim_place" in item for item in statements].count(True) == 1
    assert ["fact_place_overview" in item for item in statements].count(True) == 1
    assert ["fact_place_aspect" in item for item in statements].count(True) == 1
    assert all("fact_place_trend" not in item for item in statements)
