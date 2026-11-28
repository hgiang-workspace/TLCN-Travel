"""Preview new weather archive requests with explicit metadata; no API calls."""

import argparse
import json
from pathlib import Path

from travel_intelligence.ingestion.open_meteo_request import build_request_plan


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir", type=Path, default=Path("ingestion/weather_data"),
    )
    parser.add_argument("--limit-locations", type=int, default=1)
    args = parser.parse_args()
    print(json.dumps(
        build_request_plan(args.input_dir, args.limit_locations),
        ensure_ascii=True, indent=2,
    ))


if __name__ == "__main__":
    main()
