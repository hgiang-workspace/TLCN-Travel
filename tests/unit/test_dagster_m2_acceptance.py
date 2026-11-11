"""M2 closure gates; mocked write failures, no Qdrant/Iceberg data mutations."""

from unittest.mock import Mock

import pytest

dg = pytest.importorskip("dagster", reason="use the isolated Dagster environment")

from orchestration.dagster import jobs  # noqa: E402
from orchestration.dagster.definitions import defs  # noqa: E402
from orchestration.dagster.resources import ObservationResource  # noqa: E402
from travel_intelligence.qdrant.indexing import upsert_with_retry  # noqa: E402
from travel_intelligence.qdrant.provisioning import QdrantProvisioningError  # noqa: E402


@pytest.mark.parametrize(
    "op,config",
    [
        (
            jobs.geography_building,
            {
                "target_table": "travel.gold_v2.dim_geography",
                "taxonomy": "not-read.yaml",
                "effective_at": "not-parsed",
                "execute_writes": True,
                "preflight_only": True,
            },
        ),
    ],
)
def test_unverified_writes_block_before_input_reads_or_submission(
    monkeypatch, op, config
):
    runner = Mock()
    reader = Mock()
    monkeypatch.setattr(jobs, "_run_gold_plan", runner)
    monkeypatch.setattr(jobs, "_prepare_multisource", reader)
    with dg.build_op_context(config=config) as context:
        with pytest.raises(dg.Failure, match="Cannot combine"):
            op(context)
        assert not list(context.get_events())
    reader.assert_not_called()
    runner.assert_not_called()


def test_canonical_gold_plan_reuses_op_and_forbids_refresh():
    assert jobs.plan_tripadvisor_gold.graph.node_defs == jobs.plan_gold.graph.node_defs
    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.validate_run_config(
            jobs.plan_tripadvisor_gold,
            {"ops": {"gold_planning": {"config": {"mode": "REFRESH"}}}},
        )


def test_disabled_units_are_visible_without_extra_assets_or_write_jobs(monkeypatch):
    monkeypatch.setattr(
        ObservationResource, "discover_tables", lambda _: (("silver_v2", "review"),)
    )
    d = defs()
    dg.Definitions.validate_loadable(d)
    assert len(d.assets) == 3
    review = next(
        a for a in d.assets if a.key.to_user_string() == "iceberg/silver_v2/review"
    )
    blocked = review.metadata["disabled_execution_units"].value
    assert set(blocked) == {"tripadvisor_native_enrichment", "tripadvisor_silver_write"}
    assert all(v["status"] == "BLOCKED" for v in blocked.values())
    names = {j.name for j in d.jobs}
    assert {"index_qdrant", "activate_qdrant"}.isdisjoint(
        names
    )
    assert not d.schedules and not d.sensors
    assert all(j.tags.get("dagster/max_retries") == "0" for j in d.jobs)


def test_existing_qdrant_retry_conflict_is_preserved_and_demonstrated(monkeypatch):
    # No network: reproduce four requests after one logical write failure.
    api = Mock()
    api.upsert_points.side_effect = OSError("fixture failure")
    monkeypatch.setattr(
        "travel_intelligence.qdrant.indexing.time.sleep", lambda _: None
    )
    with pytest.raises(QdrantProvisioningError, match="after 4 attempts"):
        upsert_with_retry(api, "fixture", [("id", [1.0], {})], batch_size=1)
    assert api.upsert_points.call_count == 4
