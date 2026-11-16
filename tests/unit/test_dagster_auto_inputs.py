"""Optional input configuration and frozen resolved pins, no service writes."""

from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster")
from orchestration.dagster import jobs  # noqa: E402


def test_optional_pins_for_gold_plan_and_resume():
    for job, op, extra in (
        (jobs.plan_tripadvisor_gold, "gold_planning", {}),
        (jobs.build_tripadvisor_gold, "tripadvisor_gold_building", {"mode": "RESUME"}),
    ):
        result = dg.validate_run_config(job, {"ops": {op: {"config": extra}}})
        assert result["ops"][op]["config"]["silver_build_id"] == ""


@pytest.mark.parametrize(
    "config",
    [
        {"silver_build_id": "build"},
        {"snapshots": {"review": 1}},
    ],
)
def test_partial_explicit_config_is_never_automatically_replaced(config):
    with pytest.raises(ValueError, match="both"):
        jobs.resolve_gold_config(config)


def test_automatic_resolution_returns_frozen_actual_refs(monkeypatch):
    from travel_intelligence.gold import inputs

    pins = {name: i + 1 for i, name in enumerate(jobs.REQUIRED_SILVER_SNAPSHOTS)}
    resolve = Mock(return_value=("actual-build", pins))
    monkeypatch.setattr(inputs, "resolve_silver_inputs", resolve)
    result = jobs.resolve_gold_config({"mode": "RESUME"})
    assert result == {
        "mode": "RESUME",
        "silver_build_id": "actual-build",
        "snapshots": pins,
    }
    resolve.assert_called_once()


def test_explicit_inputs_are_preserved_without_catalog_discovery(monkeypatch):
    from travel_intelligence.gold import inputs

    resolve = Mock(side_effect=AssertionError("must not resolve"))
    monkeypatch.setattr(inputs, "resolve_silver_inputs", resolve)
    config = {"silver_build_id": "explicit", "snapshots": {"fixture": 1}}
    assert jobs.resolve_gold_config(config) == config
    resolve.assert_not_called()
