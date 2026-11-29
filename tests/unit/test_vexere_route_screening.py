import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "route_screening",
    Path(__file__).resolve().parents[2] / "scripts/ingestion/review_vexere_routes.py",
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
screen_bus_stops = module.screen_bus_stops


def test_terminal_alias_with_exact_destination():
    assert screen_bus_stops("Bến xe Miền Tây", "Bến xe Cà Mau", "Cà Mau")
    assert screen_bus_stops("Bến xe An Sương", "VP Quy Nhơn", "Quy Nhơn")


def test_wrong_direction_and_destination_stay_unresolved():
    assert not screen_bus_stops("Vũng Tàu", "Bến xe Biên Hòa", "Biên Hòa")
    assert not screen_bus_stops("Bến xe An Sương", "Bến xe Đà Lạt", "Biên Hòa")
    assert not screen_bus_stops("Sân bay", "Bến xe Cà Mau", "Cà Mau")
    assert not screen_bus_stops("Sài Gòn", "Ngã tư Vũng Tàu", "Vũng Tàu")


def test_nonbus_exact_names_and_direction():
    row = dict(
        transport_type="train",
        destination="Đà Nẵng",
        source_card_text="19:20\nGa Sài Gòn\n16h 53p\nGa Đà Nẵng",
    )
    assert module.screen_nonbus(row)
    assert not module.screen_nonbus({**row, "destination": "Hà Nội"})
    assert not module.screen_nonbus(
        {**row, "source_card_text": "Ga Đà Nẵng\nGa Sài Gòn"}
    )
    flight = dict(
        transport_type="flight",
        destination="Đà Nẵng",
        source_card_text="SGN Ga T1\nSân bay Tân Sơn Nhất\nDAD\nSân bay Đà Nẵng",
    )
    assert module.screen_nonbus(flight)
    assert not module.screen_nonbus({**flight, "destination": "Phú Thọ"})


@pytest.fixture
def crosswalk_path():
    return Path(__file__).resolve().parents[2] / "configs/geography/vexere_stop_crosswalk_v1.csv"


@pytest.fixture
def crosswalk(crosswalk_path):
    return module.load_stop_crosswalk(crosswalk_path)


def test_verified_office_is_operator_scoped_and_matches_historical_province(crosswalk):
    row = {"operator_name": "Thiện Thành Limousine", "origin": "Hồ Chí Minh", "destination": "Kiên Giang"}
    accepted, reason, evidence = module.screen_crosswalk_bus(
        row, "Văn phòng Tân Phú", "Văn phòng Rạch Giá", crosswalk,
    )
    assert accepted
    assert reason == "ordered_crosswalk_and_exact_source_text"
    assert {item["mapping_id"] for item in evidence} == {"thienthanh-tanphu", "thienthanh-rachgia"}
    assert not module.screen_crosswalk_bus(
        {**row, "operator_name": "Unverified carrier"}, "Văn phòng Tân Phú", "Văn phòng Rạch Giá", crosswalk,
    )[0]


def test_province_rollup_never_relabels_foreign_pickup_or_reversed_direction(crosswalk):
    row = {"operator_name": "A", "origin": "Hồ Chí Minh", "destination": "Kiên Giang"}
    accepted, reason, _ = module.screen_crosswalk_bus(row, "Bến xe Vũng Tàu", "Bến xe Rạch Sỏi", crosswalk)
    assert not accepted
    assert reason == "mapped_pickup_outside_requested_origin"
    assert not module.screen_crosswalk_bus(row, "Bến xe Rạch Sỏi", "Bến xe Miền Tây", crosswalk)[0]
    assert not module.screen_crosswalk_bus(row, "Bến xe Bàu Bàng", "Bến xe Rạch Sỏi", crosswalk)[0]


def test_province_membership_does_not_imply_specific_city(crosswalk):
    row = {"operator_name": "A", "origin": "Hồ Chí Minh", "destination": "Kiên Giang"}
    assert module.screen_crosswalk_bus(row, "Bến xe Miền Tây", "Bến xe Rạch Sỏi", crosswalk)[0]
    assert not module.screen_crosswalk_bus(
        {**row, "destination": "Phú Quốc"}, "Bến xe Miền Tây", "Bến xe Rạch Sỏi", crosswalk,
    )[0]


def test_unknown_or_extended_stop_does_not_match_by_substring(crosswalk):
    row = {"operator_name": "A", "origin": "Hồ Chí Minh", "destination": "Kiên Giang"}
    assert not module.screen_crosswalk_bus(row, "Bến xe Miền Tây", "Kinh 6", crosswalk)[0]
    assert not module.screen_crosswalk_bus(row, "Bến xe Miền Tây", "Bến xe Rạch Sỏi không xác định", crosswalk)[0]
    assert module.lookup_stop(crosswalk, "train", "A", "Bến xe Rạch Sỏi") is None


def test_duplicate_crosswalk_keys_are_rejected(crosswalk_path, tmp_path):
    path = tmp_path / "crosswalk.csv"
    lines = crosswalk_path.read_text(encoding="utf-8").splitlines()
    path.write_text("\n".join(lines + [lines[1]]) + "\n", encoding="utf-8")
    path.with_suffix(".sources.json").write_bytes(crosswalk_path.with_suffix(".sources.json").read_bytes())
    with pytest.raises(ValueError, match="Duplicate/conflicting"):
        module.load_stop_crosswalk(path)


def test_registry_changes_change_pinned_crosswalk_hash(crosswalk_path, tmp_path):
    import json

    path = tmp_path / "crosswalk.csv"
    path.write_bytes(crosswalk_path.read_bytes())
    registry_path = path.with_suffix(".sources.json")
    registry_path.write_bytes(crosswalk_path.with_suffix(".sources.json").read_bytes())
    before = module.load_stop_crosswalk(path)["sha256"]
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    registry["sources"][0]["evidence_note"] += " Updated source review."
    registry_path.write_text(json.dumps(registry, ensure_ascii=False), encoding="utf-8")
    assert module.load_stop_crosswalk(path)["sha256"] != before
