from pathlib import Path

import openmeteo_requests
import pandas as pd
import requests_cache
from retry_requests import retry

# Configuration
INPUT_FILE = "ingestion/collectors/openmeteo/province_long_lat.csv"
OUTPUT_DIR = Path("data/raw/weather_data")

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Load province coordinates
provinces = pd.read_csv(
    INPUT_FILE,
    sep=";",
    header=None,
    names=["province", "latitude", "longitude"],
    encoding="utf-8"
)

# Setup Open-Meteo API client
cache_session = requests_cache.CachedSession(
    ".cache",
    expire_after=-1
)

retry_session = retry(
    cache_session,
    retries=5,
    backoff_factor=0.2
)

openmeteo = openmeteo_requests.Client(
    session=retry_session
)

# API configuration
url = "https://archive-api.open-meteo.com/v1/archive"

params = {
    "latitude": provinces["latitude"].tolist(),
    "longitude": provinces["longitude"].tolist(),
    "start_date": "2020-01-01",
    "end_date": "2026-11-25",
    "daily": [
        "temperature_2m_max",
        "temperature_2m_min",
        "temperature_2m_mean",
        "rain_sum"
    ],
    "timezone": "Asia/Ho_Chi_Minh"
}

responses = openmeteo.weather_api(url, params=params)

# Validate response count
if len(responses) != len(provinces):
    raise ValueError(
        f"Expected {len(provinces)} responses, "
        f"received {len(responses)}"
    )

# Process each province
for index, (province_row, response) in enumerate(
    zip(provinces.itertuples(index=False), responses),
    start=1
):
    province_name = province_row.province
    latitude = province_row.latitude
    longitude = province_row.longitude

    print(f"\n[{index}/{len(provinces)}] {province_name}")
    print(f"Requested coordinates: {latitude}, {longitude}")
    print(
        f"Returned coordinates: "
        f"{response.Latitude()}, {response.Longitude()}"
    )
    print(f"Elevation: {response.Elevation()} m")

    # Process daily weather data
    daily = response.Daily()

    daily_data = {
        "date": pd.date_range(
            start=pd.to_datetime(
                daily.Time(), unit="s", utc=True
            ),
            end=pd.to_datetime(
                daily.TimeEnd(), unit="s", utc=True
            ),
            freq=pd.Timedelta(
                seconds=daily.Interval()
            ),
            inclusive="left"
        ).tz_convert("Asia/Ho_Chi_Minh").strftime("%Y-%m-%d"),

        "province": province_name,
        "latitude": latitude,
        "longitude": longitude,

        "temperature_2m_max":
            daily.Variables(0).ValuesAsNumpy(),

        "temperature_2m_min":
            daily.Variables(1).ValuesAsNumpy(),

        "temperature_2m_mean":
            daily.Variables(2).ValuesAsNumpy(),

        "rain_sum":
            daily.Variables(3).ValuesAsNumpy()
    }

    daily_dataframe = pd.DataFrame(data=daily_data)

    # Export CSV for each province
    file_name = f"{province_name}.csv"
    output_path = OUTPUT_DIR / file_name

    daily_dataframe.to_csv(
        output_path,
        index=False,
        encoding="utf-8"
    )

    print(f"Saved: {output_path}")
    print(f"Total records: {len(daily_dataframe)}")

print("\nCompleted exporting all provinces.")