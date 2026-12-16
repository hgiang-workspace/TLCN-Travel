import sys
from pathlib import Path

# Keep the neighboring inspect.py CLI from shadowing Python's inspect module.
if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse
from collections import Counter
from contextlib import ExitStack

import osmium
import pyarrow as pa
import pyarrow.parquet as pq
from shapely import wkt

ROOT = Path(__file__).resolve().parents[2]
PBF_FILE = ROOT / "data/raw/vietnam-261213.osm.pbf"
OUTPUT_DIR = ROOT / "data/processed/osm"

BATCH_SIZE = 5_000

LAYERS = [
    "waterways",
    "water",
    "green",
    "parks",
    "buildings",
    "landuse",
]

WATERWAYS = {
    "river",
    "stream",
    "canal",
    "ditch",
    "drain",
    "tidal_channel",
}

GREEN_NATURAL = {
    "wood",
    "grassland",
    "scrub",
}

GREEN_LANDUSE = {
    "forest",
    "grass",
    "meadow",
    "orchard",
}

LANDUSE_TYPES = {
    "residential",
    "commercial",
    "industrial",
    "retail",
    "farmland",
    "cemetery",
    "construction",
}

SCHEMA = pa.schema(
    [
        ("osm_id", pa.int64()),
        ("osm_type", pa.string()),
        ("name", pa.string()),
        ("category", pa.string()),
        ("subtype", pa.string()),
        ("geometry_type", pa.string()),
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


class LandscapeExtractor(osmium.SimpleHandler):
    def __init__(self, writers, sample):
        super().__init__()

        self.factory = osmium.geom.WKTFactory()
        self.writers = writers
        self.sample = sample
        self.rows = {layer: [] for layer in LAYERS}
        self.counts = Counter()
        self.invalid = Counter()
        self.total = 0

    def add_geometry(
        self,
        layer,
        osm_id,
        osm_type,
        name,
        subtype,
        geometry,
    ):
        if self.sample and self.counts[layer] >= 1000:
            return

        if (
            geometry.is_empty
            or not geometry.is_valid
            or geometry.geom_type
            not in {
                "LineString",
                "Polygon",
                "MultiPolygon",
            }
        ):
            self.invalid[layer] += 1
            return

        min_lon, min_lat, max_lon, max_lat = geometry.bounds

        row = {
            "osm_id": osm_id,
            "osm_type": osm_type,
            "name": name,
            "category": layer,
            "subtype": subtype,
            "geometry_type": geometry.geom_type,
            "min_lon": min_lon,
            "min_lat": min_lat,
            "max_lon": max_lon,
            "max_lat": max_lat,
            "geometry_wkb": geometry.wkb,
        }

        self.rows[layer].append(row)
        self.counts[layer] += 1
        self.total += 1

        if len(self.rows[layer]) >= BATCH_SIZE:
            self.flush(layer)

        if self.total % 50_000 == 0:
            print(
                f"Đã trích xuất {self.total:,} đối tượng...",
                flush=True,
            )

    def flush(self, layer):
        if not self.rows[layer]:
            return

        table = pa.Table.from_pylist(
            self.rows[layer],
            schema=SCHEMA,
        )

        self.writers[layer].write_table(table)
        self.rows[layer].clear()

    def way(self, way):
        waterway = way.tags.get("waterway")

        if waterway not in WATERWAYS:
            return

        if way.tags.get("area") == "yes":
            return

        if self.sample and self.counts["waterways"] >= 1000:
            return

        try:
            geometry = wkt.loads(self.factory.create_linestring(way))
        except (RuntimeError, ValueError, osmium.InvalidLocationError):
            self.invalid["waterways"] += 1
            return

        self.add_geometry(
            layer="waterways",
            osm_id=way.id,
            osm_type="way",
            name=way.tags.get("name"),
            subtype=waterway,
            geometry=geometry,
        )

    def area(self, area):
        tags = area.tags

        natural = tags.get("natural")
        landuse = tags.get("landuse")
        leisure = tags.get("leisure")
        building = tags.get("building")
        waterway = tags.get("waterway")

        targets = []

        # Mặt nước, hồ, hồ chứa.
        if (
            natural == "water"
            or landuse in {"reservoir", "basin"}
            or waterway == "riverbank"
        ):
            targets.append(
                (
                    "water",
                    tags.get("water") or natural or landuse or waterway,
                )
            )

        # Rừng, cây xanh.
        if natural in GREEN_NATURAL:
            targets.append(("green", natural))

        elif landuse in GREEN_LANDUSE:
            targets.append(("green", landuse))

        # Công viên và vườn.
        if leisure in {"park", "garden"}:
            targets.append(("parks", leisure))

        # Tòa nhà.
        if building and building != "no":
            targets.append(("buildings", building))

        # Vùng sử dụng đất.
        if landuse in LANDUSE_TYPES:
            targets.append(("landuse", landuse))

        if self.sample:
            targets = [
                (layer, subtype)
                for layer, subtype in targets
                if self.counts[layer] < 1000
            ]

        if not targets:
            return

        try:
            geometry = wkt.loads(self.factory.create_multipolygon(area))
        except (RuntimeError, ValueError, osmium.InvalidLocationError):
            for layer, _ in targets:
                self.invalid[layer] += 1
            return

        for layer, subtype in targets:
            self.add_geometry(
                layer=layer,
                osm_id=area.orig_id(),
                osm_type="way" if area.from_way() else "relation",
                name=tags.get("name"),
                subtype=subtype,
                geometry=geometry,
            )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--full",
        action="store_true",
        help="Trích xuất toàn bộ dữ liệu",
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

    suffix = "" if args.full else "_sample"

    outputs = {layer: output_dir / f"{layer}{suffix}.parquet" for layer in LAYERS}

    temporary = {
        layer: path.with_suffix(".parquet.tmp") for layer, path in outputs.items()
    }

    for path in [*outputs.values(), *temporary.values()]:
        if path.exists():
            raise FileExistsError(f"File đã tồn tại: {path}")

    print("========== BẮT ĐẦU ==========")
    print("File:", pbf)
    print("Chế độ:", "Toàn bộ" if args.full else "Thử nghiệm")
    print("Đang xử lý OSM areas và waterways...", flush=True)

    with ExitStack() as stack:
        writers = {
            layer: stack.enter_context(
                pq.ParquetWriter(
                    temporary[layer],
                    schema,
                    compression="zstd",
                )
            )
            for layer in LAYERS
        }

        handler = LandscapeExtractor(
            writers=writers,
            sample=not args.full,
        )

        handler.apply_file(
            str(pbf),
            locations=True,
            idx="flex_mem",
        )

        for layer in LAYERS:
            handler.flush(layer)

    for layer in LAYERS:
        rows = pq.ParquetFile(temporary[layer]).metadata.num_rows

        if rows != handler.counts[layer]:
            raise RuntimeError(f"Số dòng không khớp: {layer}")

        if rows == 0:
            raise RuntimeError(f"Không có dữ liệu: {layer}")

    print("\n========== KẾT QUẢ ==========")

    for layer in LAYERS:
        temporary[layer].rename(outputs[layer])

        size_mb = outputs[layer].stat().st_size / (1024 * 1024)

        print(
            f"{layer:<15}"
            f" Hợp lệ: {handler.counts[layer]:>10,}"
            f" | Lỗi: {handler.invalid[layer]:>7,}"
            f" | {size_mb:.2f} MB"
        )

    print(f"\nTổng đối tượng: {handler.total:,}")
    print("Hoàn thành!")


if __name__ == "__main__":
    main()
