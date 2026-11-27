import importlib.util
from pathlib import Path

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
