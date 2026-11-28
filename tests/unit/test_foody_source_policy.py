import importlib.util
import json
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "foody_mapping",
    Path(__file__).resolve().parents[2] / "scripts/silver/foody_mapping.py",
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def record(url="https://www.foody.vn/city/place", rating=8):
    return dict(
        source_id="foody",
        batch_id="b",
        source_row_index=0,
        manifest_key="m",
        payload_hash="h",
        payload_json=json.dumps(
            dict(
                name="A",
                source_url=url,
                rating_avg=rating,
                price_min=100,
                price_max=1500000,
                review_count=4,
            )
        ),
    )


def test_source_schema_policy_does_not_multiply_price():
    row = module.map_record(record(), "build")
    assert row["currency"] == "VND" and row["rating_scale"] == 10
    assert row["price_min_source"] == 100
    assert row["price_unit_verified"] and row["rating_scale_verified"]


def test_unknown_source_and_invalid_rating():
    row = module.map_record(record("https://foody.vn.example.org/place"), "build")
    assert row["currency"] is None and not row["price_unit_verified"]
    assert (
        "RATING_OUT_OF_SCALE"
        in module.map_record(record(rating=11), "b")["quality_codes"]
    )
    row = module.map_record(record(rating=None), "b")
    assert row["rating_source"] is None
    assert "MISSING_OR_INVALID_RATING" in row["quality_codes"]
