"""Load Foody observations from the existing restaurant Bronze batches."""

from pathlib import Path

from scripts.silver import foody_mapping
from scripts.silver.commit_weather import load_silver


def map_rows(records, build_id):
    rows = []
    for record in records:
        if record["record_type"] != "restaurant":
            raise ValueError("Expected Foody restaurant records")
        rows.append(foody_mapping.map_record(record, build_id))
    return rows


if __name__ == "__main__":
    load_silver(
        "foody_place_observation", "foody", ("restaurant",), map_rows,
        version="foody-place-silver-v1",
        source_files=[Path(__file__).resolve(), Path(foody_mapping.__file__)],
        selection="largest",
    )
