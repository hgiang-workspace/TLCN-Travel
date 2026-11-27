import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.silver import commit_tripadvisor_v2_candidate as retired_commit
from scripts.silver.load_tripadvisor_v2 import ddl_statements, parse_args
from travel_intelligence.silver.tripadvisor_v2 import SILVER_TABLES


def test_native_loader_ddl_contains_exact_target_set():
    statements = ddl_statements()

    assert len(statements) == len(SILVER_TABLES) + 1
    assert statements[0] == "CREATE NAMESPACE IF NOT EXISTS travel.silver_v2"
    assert {
        statement.split("travel.silver_v2.", 1)[1].split()[0]
        for statement in statements[1:]
    } == set(SILVER_TABLES)


def test_retired_commit_entrypoint_stays_disabled():
    with pytest.raises(RuntimeError, match="RETIRED"):
        retired_commit.main()


def test_physical_modes_are_mutually_exclusive(monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "loader",
            "--manifest-key",
            "manifest.json",
            "--review-snapshot",
            "1",
            "--aspect-snapshot",
            "2",
            "--run-snapshot",
            "3",
            "--code-commit",
            "abc",
            "--execution-manifest-timestamp",
            "2026-01-01T00:00:00Z",
            "--provision-only",
            "--execute-writes",
        ],
    )
    with pytest.raises(SystemExit):
        parse_args()
