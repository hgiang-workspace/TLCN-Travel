from pathlib import Path

import pyarrow.parquet as pq
from shapely import wkb


FILE = Path("data/processed/osm/roads_sample.parquet")

table = pq.read_table(FILE)

print("========== THÔNG TIN ==========")
print("Số dòng:", table.num_rows)
print("Số cột:", table.num_columns)
print(table.schema)

valid = 0
invalid = 0
samples = 0

for row in table.to_pylist():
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