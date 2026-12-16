import sys
from pathlib import Path

# Keep the neighboring inspect.py CLI from shadowing Python's inspect module.
if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse
from collections import Counter

import osmium
import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import LineString

# Giữ đường dẫn tương đối vì đã đọc thành công.
ROOT = Path(__file__).resolve().parents[2]
PBF_FILE = ROOT / "data/raw/vietnam-261213.osm.pbf"

OUTPUT_DIR = ROOT / "data/processed/osm"

BATCH_SIZE = 10_000


ROAD_TYPES = {
    "motorway",
    "motorway_link",
    "trunk",
    "trunk_link",
    "primary",
    "primary_link",
    "secondary",
    "secondary_link",
    "tertiary",
    "tertiary_link",
    "residential",
    "unclassified",
    "service",
    "living_street",
    "pedestrian",
    "footway",
    "cycleway",
    "path",
    "track",
    "steps",
}


SCHEMA = pa.schema(
    [
        ("osm_id", pa.int64()),
        ("name", pa.string()),
        ("highway", pa.string()),
        ("ref", pa.string()),
        ("oneway", pa.string()),
        ("bridge", pa.string()),
        ("tunnel", pa.string()),
        ("surface", pa.string()),
        ("maxspeed", pa.string()),
        ("node_count", pa.int32()),
        ("min_lon", pa.float64()),
        ("min_lat", pa.float64()),
        ("max_lon", pa.float64()),
        ("max_lat", pa.float64()),
        ("geometry_wkb", pa.binary()),
    ],
    metadata={
        b"geometry_encoding": b"WKB",
        b"crs": b"EPSG:4326",
        b"source": b"OpenStreetMap",
        b"source_file": PBF_FILE.name.encode(),
    },
)


class SampleComplete(Exception):
    pass


class RoadExtractor(osmium.SimpleHandler):
    def __init__(self, writer, limit):
        super().__init__()

        self.writer = writer
        self.limit = limit
        self.rows = []

        self.total = 0
        self.invalid = 0
        self.road_types = Counter()

    def way(self, way):
        tags = way.tags
        highway = tags.get("highway")

        if highway not in ROAD_TYPES:
            return

        # Loại các đối tượng được đánh dấu là vùng.
        if tags.get("area") == "yes":
            return

        if len(way.nodes) < 2:
            self.invalid += 1
            return

        coordinates = []

        for node in way.nodes:
            if not node.location.valid():
                self.invalid += 1
                return

            coordinates.append((node.location.lon, node.location.lat))

        line = LineString(coordinates)

        if line.is_empty or not line.is_valid or line.length == 0:
            self.invalid += 1
            return

        min_lon, min_lat, max_lon, max_lat = line.bounds

        row = {
            "osm_id": way.id,
            "name": tags.get("name"),
            "highway": highway,
            "ref": tags.get("ref"),
            "oneway": tags.get("oneway"),
            "bridge": tags.get("bridge"),
            "tunnel": tags.get("tunnel"),
            "surface": tags.get("surface"),
            "maxspeed": tags.get("maxspeed"),
            "node_count": len(coordinates),
            "min_lon": min_lon,
            "min_lat": min_lat,
            "max_lon": max_lon,
            "max_lat": max_lat,
            "geometry_wkb": line.wkb,
        }

        self.rows.append(row)

        self.total += 1
        self.road_types[highway] += 1

        if len(self.rows) >= BATCH_SIZE:
            self.flush()

        if self.total % 100_000 == 0:
            print(
                f"Đã xử lý {self.total:,} đoạn đường...",
                flush=True,
            )

        if self.limit and self.total >= self.limit:
            raise SampleComplete

    def flush(self):
        if not self.rows:
            return

        table = pa.Table.from_pylist(
            self.rows,
            schema=SCHEMA,
        )

        self.writer.write_table(table)
        self.rows.clear()


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--full",
        action="store_true",
        help="Trích xuất toàn bộ đường giao thông",
    )

    parser.add_argument("--pbf", type=Path, default=PBF_FILE)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    args = parser.parse_args()
    pbf = args.pbf
    output_dir = args.output_dir

    if not pbf.is_file():
        raise FileNotFoundError(pbf)

    schema = SCHEMA.with_metadata(
        {**SCHEMA.metadata, b"source_file": pbf.name.encode()}
    )
    output_dir.mkdir(parents=True, exist_ok=True)

    if args.full:
        output_file = output_dir / "roads.parquet"
        limit = None
    else:
        output_file = output_dir / "roads_sample.parquet"
        limit = 10_000

    temp_file = output_file.with_suffix(".parquet.tmp")

    if output_file.exists() or temp_file.exists():
        raise FileExistsError(
            "File kết quả hoặc file tạm đã tồn tại. Hãy kiểm tra trước khi chạy lại."
        )

    print("Đang đọc:", pbf)
    print("Đầu ra:", output_file)
    print("Chế độ:", "Toàn bộ" if args.full else "Thử nghiệm")
    print("Đang lập chỉ mục tọa độ OSM...", flush=True)

    with pq.ParquetWriter(
        temp_file,
        schema,
        compression="zstd",
    ) as writer:
        handler = RoadExtractor(writer, limit)

        try:
            handler.apply_file(
                str(pbf),
                locations=True,
                idx="flex_mem",
            )
        except SampleComplete:
            pass

        handler.flush()

    if handler.total == 0:
        raise RuntimeError("Không trích xuất được đoạn đường nào.")

    saved_rows = pq.ParquetFile(temp_file).metadata.num_rows

    if saved_rows != handler.total:
        raise RuntimeError("Số dòng Parquet không khớp.")

    temp_file.rename(output_file)

    print("\n========== KẾT QUẢ ==========")
    print(f"Đường hợp lệ: {handler.total:,}")
    print(f"Đường không hợp lệ: {handler.invalid:,}")
    print(f"Số dòng Parquet: {saved_rows:,}")

    print("\n========== LOẠI ĐƯỜNG ==========")

    for road_type, count in handler.road_types.most_common():
        print(f"{road_type:<25} {count:>12,}")

    size_mb = output_file.stat().st_size / (1024 * 1024)

    print(f"\nDung lượng: {size_mb:.2f} MB")
    print(f"Đã lưu: {output_file}")
    print("Hoàn thành!")


if __name__ == "__main__":
    main()
