"""Fetch one batch of Open-Meteo forecasts for the PostgreSQL city catalog."""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from time import sleep
from typing import Any
from zoneinfo import ZoneInfo

REPO = Path(__file__).resolve().parents[3]
VIETNAM = ZoneInfo("Asia/Ho_Chi_Minh")
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_FIELDS = ("temperature_2m", "rain")
DAILY_FIELDS = (
    "temperature_2m_max",
    "temperature_2m_min",
    "rain_sum",
    "wind_speed_10m_max",
)


def run_weather_sql(sql: str, **variables: str) -> str:
    command = [
        "docker",
        "compose",
        "--env-file",
        str(REPO / ".env"),
        "-f",
        str(REPO / "infra/compose/compose.lakehouse.yaml"),
        "exec",
        "-T",
        "postgres",
        "sh",
        "-ec",
        'exec psql -X -qAt -w -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" '
        '-d weather_streaming "$@"',
        "sh",
    ]
    for name, value in variables.items():
        command.extend(("-v", f"{name}={value}"))
    try:
        result = subprocess.run(
            command, input=sql, text=True, capture_output=True, check=True, timeout=30
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise RuntimeError("PostgreSQL weather_streaming command failed") from error
    return result.stdout


def read_cities(city_id: str | None = None) -> list[dict[str, Any]]:
    cities = json.loads(
        run_weather_sql("""
BEGIN READ ONLY;
SELECT coalesce(json_agg(city ORDER BY city_id), '[]'::json)
FROM (SELECT city_id, latitude, longitude FROM weather_streaming.cities) AS city;
COMMIT;
""")
    )
    if city_id is not None:
        cities = [city for city in cities if city["city_id"] == city_id]
    if not cities:
        if city_id is not None:
            raise ValueError(
                f"City {city_id!r} is missing from weather_streaming.cities"
            )
        raise ValueError("weather_streaming.cities is empty")

    for city in cities:
        for field, bounds in (("latitude", 90), ("longitude", 180)):
            value = city[field]
            if not isinstance(value, (float, int)) or not -bounds <= value <= bounds:
                raise ValueError(f"Invalid {field} for city {city['city_id']!r}")
    return cities


def forecast_params(city: dict[str, Any], day: date) -> dict[str, Any]:
    return {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "timezone": VIETNAM.key,
        "start_date": day.isoformat(),
        "end_date": (day + timedelta(days=7)).isoformat(),
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "wind_speed_unit": "kmh",
        "hourly": list(HOURLY_FIELDS),
        "daily": list(DAILY_FIELDS),
    }


def _request(client: Any, city: dict[str, Any], day: date) -> Any:
    from niquests.exceptions import ConnectionError as HTTPConnectionError
    from niquests.exceptions import Timeout
    from openmeteo_requests.Client import OpenMeteoRequestsError

    params = forecast_params(city, day)
    for attempt in range(2):
        try:
            responses = client.weather_api(FORECAST_URL, params=params, timeout=(3, 15))
        except OpenMeteoRequestsError as error:
            cause = error.__cause__
            response = getattr(cause, "response", None)
            temporary = isinstance(cause, (HTTPConnectionError, Timeout)) or (
                response is not None and 500 <= response.status_code < 600
            )
            if attempt or not temporary:
                raise RuntimeError(
                    f"Open-Meteo error for {city['city_id']}: {error}"
                ) from error
            sleep(1)
        else:
            if len(responses) != 1:
                raise ValueError(
                    f"Expected one forecast response for {city['city_id']}"
                )
            return responses[0]


def _utc_text(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def forecast_rows(
    block: Any,
    fields: dict[str, tuple[int, int, int | None]],
    *,
    city_id: str,
    day: date,
    fetched_at: datetime,
    hourly: bool,
) -> list[dict[str, Any]]:
    interval = 3600 if hourly else 86400
    first_day = day if hourly else day + timedelta(days=1)
    first = int(datetime.combine(first_day, time.min, VIETNAM).timestamp())
    expected = range(first, first + interval * (24 if hourly else 7), interval)

    if block is None or block.Interval() != interval:
        raise ValueError(f"Missing or invalid forecast interval for {city_id}")
    timestamps = range(block.Time(), block.TimeEnd(), interval)
    if expected[0] not in timestamps or expected[-1] not in timestamps:
        raise ValueError(f"Incomplete forecast window for {city_id}")
    if block.VariablesLength() != len(fields):
        raise ValueError(f"Unexpected forecast variables for {city_id}")

    variables = {}
    for index, (name, (kind, altitude, aggregation)) in enumerate(fields.items()):
        variable = block.Variables(index)
        if (
            variable is None
            or variable.Variable() != kind
            or variable.Altitude() != altitude
            or (aggregation is not None and variable.Aggregation() != aggregation)
            or variable.ValuesLength() != len(timestamps)
        ):
            raise ValueError(f"Invalid forecast series {name} for {city_id}")
        variables[name] = variable

    rows = []
    for timestamp in expected:
        stamp = datetime.fromtimestamp(timestamp, UTC)
        row = {"city_id": city_id, "fetched_at": _utc_text(fetched_at)}
        if hourly:
            row["forecast_time"] = _utc_text(stamp)
        else:
            row["forecast_date"] = stamp.astimezone(VIETNAM).date().isoformat()
        for name, variable in variables.items():
            value = variable.Values(timestamps.index(timestamp))
            row[name] = (
                float(value) if value is not None and math.isfinite(value) else None
            )
        rows.append(row)
    return rows


def fetch_forecasts(
    cities: list[dict[str, Any]], day: date
) -> dict[str, list[dict[str, Any]]]:
    from openmeteo_requests import Client
    from openmeteo_sdk.Aggregation import Aggregation
    from openmeteo_sdk.Variable import Variable

    hourly_fields = {
        "temperature_2m": (Variable.temperature, 2, None),
        "rain": (Variable.rain, 0, None),
    }
    daily_fields = {
        "temperature_2m_max": (Variable.temperature, 2, Aggregation.maximum),
        "temperature_2m_min": (Variable.temperature, 2, Aggregation.minimum),
        "rain_sum": (Variable.rain, 0, Aggregation.sum),
        "wind_speed_10m_max": (Variable.wind_speed, 10, Aggregation.maximum),
    }
    client = Client()
    records = {"hourly": [], "daily": []}
    for city in cities:
        response = _request(client, city, day)
        fetched_at = datetime.now(UTC)
        records["hourly"].extend(
            forecast_rows(
                response.Hourly(),
                hourly_fields,
                city_id=city["city_id"],
                day=day,
                fetched_at=fetched_at,
                hourly=True,
            )
        )
        records["daily"].extend(
            forecast_rows(
                response.Daily(),
                daily_fields,
                city_id=city["city_id"],
                day=day,
                fetched_at=fetched_at,
                hourly=False,
            )
        )
    return records


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--city-id", help="Fetch a single city ID for a manual check")
    args = parser.parse_args()

    try:
        day = datetime.now(VIETNAM).date()
        records = fetch_forecasts(read_cities(args.city_id), day)
        print(json.dumps(records, ensure_ascii=False, allow_nan=False))
    except (RuntimeError, ValueError, ModuleNotFoundError) as error:
        print(f"Weather forecast failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
