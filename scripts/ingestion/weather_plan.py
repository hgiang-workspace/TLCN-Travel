"""Inspect existing daily weather CSVs; no network or storage writes."""

import argparse
import json
from pathlib import Path

from travel_intelligence.ingestion.weather import inspect_weather


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir", type=Path, default=Path("ingestion/weather_data"),
    )
    args = parser.parse_args()
    print(json.dumps(inspect_weather(args.input_dir), ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
