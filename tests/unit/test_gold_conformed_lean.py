"""Single-calendar B2B migration preserves monthly measures and source identities."""

import copy
import importlib.util
import re
from pathlib import Path

import pytest

from travel_intelligence.gold.conformed_lean import project_lean, validate_lean
from travel_intelligence.gold.conformed_lean_contracts import (
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
)
from travel_intelligence.gold.conformed_m1 import fingerprint
from travel_intelligence.gold.conformed_social import build_social

ROOT = Path(__file__).resolve().parents[2]


def load_file(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fixture():
    module = load_file(
        "lean_social_fixture", "tests/unit/test_gold_conformed_social.py"
    )
    base, videos, inputs, rules = module.fixture()
    full, _ = build_social(base, videos, build_inputs=inputs, province_rules=rules)
    return full, inputs


def test_active_b2b_has_one_date_dimension_and_no_unused_dimension_foreign_keys():
    full, inputs = fixture()
    lean, report = project_lean(full, build_inputs=inputs)
    assert len(lean) == len(TABLES) == 21
    assert not set(lean) & {
        "dim_month",
        "dim_entity",
        "dim_domain",
        "dim_transport_mode",
    }
    assert report["lean_projection"]["retained_table_row_counts_unchanged"] is True
    for table in TABLES:
        fields = {
            s.strip().split()[0]
            for s in re.split(r",\s*(?![^()]*\))", table.columns_sql)
        }
        assert not fields & {"month_sk", "entity_sk", "domain_sk", "mode_sk"}
        assert all(set(row) == fields for row in lean[table.name]), table.name


def test_monthly_date_keys_do_not_expand_months_to_daily_observations():
    full, inputs = fixture()
    lean, _ = project_lean(full, build_inputs=inputs)
    dates = {r["date_sk"]: r for r in lean["dim_date"]}
    for name in ("fact_search_interest_monthly", "fact_weather_monthly"):
        assert len(lean[name]) == len(full[name])
        for old, new in zip(full[name], lean[name], strict=True):
            assert new["period_start_date_sk"] == old["month_sk"] * 100 + 1
            assert dates[new["period_start_date_sk"]]["calendar_date"].day == 1
    assert lean["dim_date"] == full["dim_date"]


def test_weather_and_trends_measures_preserve_values_and_denominators():
    full, inputs = fixture()
    lean, _ = project_lean(full, build_inputs=inputs)
    for old, new in zip(
        full["fact_weather_monthly"], lean["fact_weather_monthly"], strict=True
    ):
        for field in (
            "temperature_daily_mean_sum",
            "temperature_mean_c",
            "rain_sum_mm",
            "expected_days",
            "available_days",
            "valid_temperature_days",
            "valid_rain_days",
        ):
            assert new[field] == old[field]
    assert [r["interest_score"] for r in lean["fact_search_interest_monthly"]] == [
        r["interest_score"] for r in full["fact_search_interest_monthly"]
    ]


def test_inline_mode_keeps_prices_durations_operator_and_train_service_code():
    full, inputs = fixture()
    lean, _ = project_lean(full, build_inputs=inputs)
    modes = {r["mode_sk"]: r["mode_code"] for r in full["dim_transport_mode"]}
    for old, new in zip(
        full["fact_transport_offer_snapshot"],
        lean["fact_transport_offer_snapshot"],
        strict=True,
    ):
        assert new["transport_type"] == modes[old["mode_sk"]]
        for field in (
            "price_vnd",
            "duration_min",
            "operator_sk",
            "service_code_raw",
            "requested_origin_raw",
            "requested_destination_raw",
        ):
            assert new[field] == old[field]


def test_resolved_identity_data_cannot_be_silently_omitted():
    full, inputs = fixture()
    full["dim_entity"].append(
        {"release_id": fingerprint(inputs), "entity_sk": "resolved"}
    )
    with pytest.raises(ValueError, match="Resolved canonical entities"):
        project_lean(full, build_inputs=inputs)


def test_month_period_cannot_reference_a_middle_of_month_day():
    full, inputs = fixture()
    lean, _ = project_lean(full, build_inputs=inputs)
    lean["fact_search_interest_monthly"][0]["period_start_date_sk"] += 1
    with pytest.raises(ValueError, match="day 1"):
        validate_lean(lean, fingerprint(inputs))


def test_projection_does_not_mutate_v1_and_is_stable_on_repeat():
    full, inputs = fixture()
    before = copy.deepcopy(full)
    _, first = project_lean(full, build_inputs=inputs)
    _, second = project_lean(full, build_inputs=inputs)
    assert first["table_content_fingerprints"] == second["table_content_fingerprints"]
    assert full == before


def test_date_foreign_keys_target_unique_date_pk_and_sql_stays_in_v2():
    cli = load_file("lean_cli_sql_fixture", "scripts/gold/build_conformed_lean.py")
    pins = {
        t.name: {"table": t.qualified_name(NAMESPACE), "snapshot_id": "1"}
        for t in TABLES
    }
    counts, refs = cli.verification_sql(
        pins, "sha256:" + "a" * 64, TABLES, KEYS, REFERENCES
    )
    assert len(REFERENCES) == 55
    assert "dim_month" not in counts + refs
    assert "gold_candidate_conformed_v1" not in counts + refs
    assert "period_start_date_sk" in refs and "p.date_sk" in refs
    assert "c.release_id = p.release_id" in refs


def test_write_guard_precedes_spark(monkeypatch):
    cli = load_file("lean_cli_guard_fixture", "scripts/gold/build_conformed_lean.py")
    monkeypatch.setattr(
        cli,
        "prepare",
        lambda root, args: ({"synthetic": True}, {}, {}, {}, {}, {}, None, {}, {}),
    )
    with pytest.raises(ValueError, match="WRITE requires"):
        cli.main(["--execute-writes"])
