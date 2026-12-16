from collections import Counter
from pathlib import Path

import osmium


PBF_FILE = Path("data/raw/osm/vietnam-261213.osm.pbf")


class OSMInspector(osmium.SimpleHandler):
    def __init__(self):
        super().__init__()

        self.node_count = 0
        self.way_count = 0
        self.relation_count = 0

        self.highways = Counter()
        self.waterways = Counter()
        self.natural = Counter()
        self.landuse = Counter()
        self.leisure = Counter()
        self.tourism = Counter()
        self.amenities = Counter()

        self.building_count = 0
        self.road_samples = []

    def node(self, node):
        self.node_count += 1

        if "tourism" in node.tags:
            self.tourism[node.tags["tourism"]] += 1

        if "amenity" in node.tags:
            self.amenities[node.tags["amenity"]] += 1

        if self.node_count % 1_000_000 == 0:
            print(f"Đã đọc {self.node_count:,} nodes...")

    def way(self, way):
        self.way_count += 1

        tags = way.tags

        if "highway" in tags:
            self.highways[tags["highway"]] += 1

            if "name" in tags and len(self.road_samples) < 10:
                self.road_samples.append(
                    {
                        "id": way.id,
                        "name": tags["name"],
                        "highway": tags["highway"],
                        "nodes": len(way.nodes),
                    }
                )

        if "building" in tags:
            self.building_count += 1

        if "waterway" in tags:
            self.waterways[tags["waterway"]] += 1

        if "natural" in tags:
            self.natural[tags["natural"]] += 1

        if "landuse" in tags:
            self.landuse[tags["landuse"]] += 1

        if "leisure" in tags:
            self.leisure[tags["leisure"]] += 1

        if "tourism" in tags:
            self.tourism[tags["tourism"]] += 1

        if "amenity" in tags:
            self.amenities[tags["amenity"]] += 1

        if self.way_count % 100_000 == 0:
            print(f"Đã đọc {self.way_count:,} ways...")

    def relation(self, relation):
        self.relation_count += 1


def print_stats(title, counter):
    print(f"\n========== {title} ==========")

    for key, count in counter.most_common(20):
        print(f"{key:<30} {count:>12,}")


def main():
    if not PBF_FILE.is_file():
        raise FileNotFoundError(PBF_FILE)

    print("Đang đọc file:", PBF_FILE)

    handler = OSMInspector()

    handler.apply_file(
        str(PBF_FILE),
        locations=False,
    )

    print("\n========== TỔNG QUAN ==========")
    print(f"Nodes:       {handler.node_count:,}")
    print(f"Ways:        {handler.way_count:,}")
    print(f"Relations:   {handler.relation_count:,}")
    print(f"Highway ways:{sum(handler.highways.values()):,}")
    print(f"Building ways: {handler.building_count:,}")

    print_stats("ĐƯỜNG GIAO THÔNG", handler.highways)
    print_stats("SÔNG SUỐI", handler.waterways)
    print_stats("TỰ NHIÊN", handler.natural)
    print_stats("SỬ DỤNG ĐẤT", handler.landuse)
    print_stats("GIẢI TRÍ", handler.leisure)
    print_stats("DU LỊCH", handler.tourism)
    print_stats("TIỆN ÍCH", handler.amenities)

    print("\n========== MẪU ĐƯỜNG ==========")

    for road in handler.road_samples:
        print(road)

    print("\nHoàn thành kiểm tra OSM.")


if __name__ == "__main__":
    main()