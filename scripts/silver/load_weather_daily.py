"""Load native, validated Open-Meteo Archive observations into Silver."""

from pathlib import Path

from scripts.silver.commit_weather import ROOT, load_silver
from travel_intelligence.ingestion.weather_archive import RECORD_TYPE, SOURCE_ID
from travel_intelligence.silver.weather_archive import map_record

SOURCE_FILES = (
    "src/travel_intelligence/ingestion/adapters.py",
    "src/travel_intelligence/ingestion/open_meteo_capture.py",
    "src/travel_intelligence/ingestion/open_meteo_request.py",
    "src/travel_intelligence/ingestion/weather_archive.py",
    "src/travel_intelligence/silver/weather.py",
    "src/travel_intelligence/silver/weather_archive.py",
)


def map_rows(records, build_id):
    rows, point_days = [], set()
    for record in records:
        row = map_record(record, build_id)
        key = row["source_point_sk"], row["source_date"]
        if key in point_days:
            raise ValueError(f"Duplicate weather source-point day: {key}")
        point_days.add(key)
        rows.append(row)
    return rows


if __name__ == "__main__":
    load_silver(
        "weather_daily", SOURCE_ID, (RECORD_TYPE,), map_rows,
        version="weather-archive-daily-silver-v1",
        source_files=[Path(__file__).resolve(), *(ROOT / name for name in SOURCE_FILES)],
        selection="largest",
    )
