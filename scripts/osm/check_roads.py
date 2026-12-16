import sys
from pathlib import Path

# Keep the neighboring inspect.py CLI from shadowing Python's inspect module.
if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse

import pyarrow.parquet as pq
from shapely import wkb

parser = argparse.ArgumentParser()
parser.add_argument(
    "--input",
    type=Path,
    default=Path(__file__).resolve().parents[2]
    / "data/processed/osm/roads_sample.parquet",
)
FILE = parser.parse_args().input

table = pq.ParquetFile(FILE)

print("========== THÔNG TIN ==========")
print("Số dòng:", table.metadata.num_rows)
print("Số cột:", len(table.schema_arrow))
print(table.schema_arrow)

valid = 0
invalid = 0
samples = 0

for batch in table.iter_batches(batch_size=1000):
    for row in batch.to_pylist():
        geometry = wkb.loads(row["geometry_wkb"])

        if (
            geometry.is_valid
            and not geometry.is_empty
            and geometry.geom_type == "LineString"
        ):
            valid += 1
        else:
            invalid += 1

        if row["name"] and samples < 5:
            print("\n========== ĐOẠN ĐƯỜNG ==========")
            print("OSM ID:", row["osm_id"])
            print("Tên đường:", row["name"])
            print("Loại đường:", row["highway"])
            print("Số điểm:", row["node_count"])
            print("Kiểu hình học:", geometry.geom_type)
            print("Tọa độ:", list(geometry.coords)[:5])

            samples += 1

print("\n========== KẾT QUẢ ==========")
print("Geometry hợp lệ:", valid)
print("Geometry không hợp lệ:", invalid)
