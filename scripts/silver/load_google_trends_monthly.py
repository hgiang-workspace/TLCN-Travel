"""Load the source's monthly Google Trends series for the existing Gold contract."""

from functools import partial
from pathlib import Path

from scripts.silver import load_google_trend
from scripts.silver.commit_weather import load_silver


def map_months(records, build_id):
    rows = load_google_trend.map_rows(records, build_id)
    for row in rows:
        day = row.pop("observation_date")
        collected = row["collected_at_utc"]
        row["period_start"] = day
        row["period_open_at_collection"] = (
            (day.year, day.month) == (collected.year, collected.month)
        )
    return rows


if __name__ == "__main__":
    load_silver(
        "google_trends_monthly", "google_trends", (load_google_trend.RECORD_TYPE,),
        map_months, version="google-trend-monthly-silver-v1",
        source_files=[
            Path(__file__).resolve(),
            Path(load_google_trend.__file__),
            Path(load_google_trend.google_trends.__file__),
        ],
        select=partial(load_google_trend.select_batches, grain="monthly"),
        selection="all",
    )
