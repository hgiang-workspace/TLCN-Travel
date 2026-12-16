"""Reviewed local scopes and the existing VN63 map, in WGS84 longitude/latitude."""

import csv
import json
import subprocess
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import osmium
import shapely
import yaml

from travel_intelligence.ingestion.osm import ROOT, file_hash, object_store

RULES = ROOT / "configs/geography/destination_boundaries.yaml"
HDX = ROOT / "artifacts/geography/vietnam-adm1-hdx-2020.geojson"
CROSSWALK = HDX.with_name(HDX.stem + "-crosswalk.csv")
METADATA = HDX.with_suffix(".metadata.json")


def source_inputs(pbf, as_of):
    rules = yaml.safe_load(RULES.read_text())
    checksum = file_hash(pbf)
    if checksum != rules["pbf_sha256"]:
        raise ValueError("PBF differs from the reviewed destination mapping")
    key = f"bronze/osm/raw/sha256={checksum}/snapshot.json"
    with object_store() as store:
        raw = store.get(key)
    if not raw:
        raise ValueError(f"Missing raw snapshot receipt: {key}")
    receipt = json.loads(raw)
    if receipt["input_sha256"] != checksum or any(
        datetime.fromisoformat(receipt[k]) > as_of
        for k in ("snapshot_at", "collected_at")
    ):
        raise ValueError("Raw snapshot checksum or run cutoff mismatch")
    meta = json.loads(METADATA.read_text())
    if (
        file_hash(HDX) != meta["sha256"]
        or file_hash(CROSSWALK) != rules["crosswalk_sha256"]
    ):
        raise ValueError("HDX or crosswalk checksum mismatch")
    return {
        "pbf": checksum,
        "snapshot_at": receipt["snapshot_at"],
        "receipt": key,
        "hdx": meta["sha256"],
        "hdx_metadata": file_hash(METADATA),
        "crosswalk": rules["crosswalk_sha256"],
        "mapping": file_hash(RULES),
    }


def province_shapes(provinces):
    with CROSSWALK.open() as handle:
        links = list(csv.DictReader(handle))
    by_shape = {r["shape_id"]: r for r in links}
    shapes = {}
    for feature in json.loads(HDX.read_text())["features"]:
        properties = feature["properties"]
        shape_id = properties["shapeID"]
        link = by_shape.pop(shape_id)
        key = link["province_id"].removeprefix("vn63:")
        if (
            key in shapes
            or provinces[key] != link["province_name"]
            or properties["shapeName"] != link["shape_name"]
        ):
            raise ValueError(f"HDX crosswalk mismatch for {shape_id}")
        shapes[key] = shape_id, shapely.from_geojson(json.dumps(feature["geometry"]))
    if by_shape or len(links) != 63 or shapes.keys() != provinces.keys():
        raise ValueError("Expected one HDX shape per VN63 province")
    return shapes


def osm_shapes(pbf, local):
    ids = {rule["relation"] for rule in local.values()}
    if len(ids) != len(local):
        raise ValueError("Duplicate destination relation")
    factory = osmium.geom.WKBFactory()
    shapes = {}
    with TemporaryDirectory() as work:
        path = str(Path(work) / "scopes.osm.pbf")
        subprocess.run(
            [
                "osmium",
                "getid",
                "-r",
                "-o",
                path,
                str(pbf),
                *[f"r{i}" for i in sorted(ids)],
            ],
            check=True,
        )
        tags = {
            r.id: dict(r.tags)
            for r in osmium.FileProcessor(path, osmium.osm.RELATION)
            if r.id in ids
        }
        for area in osmium.FileProcessor(path).with_locations().with_areas():
            if not area.is_area() or area.from_way() or area.orig_id() not in ids:
                continue
            rid = area.orig_id()
            if rid in shapes:
                raise ValueError(f"Repeated OSM area {rid}")
            shape = shapely.from_wkb(factory.create_multipolygon(area))
            shapes[rid] = shape.geoms[0] if len(shape.geoms) == 1 else shape
    if shapes.keys() != ids:
        raise ValueError(f"Missing OSM areas: {ids - shapes.keys()}")
    return tags, shapes


def check_local(row, rule, tags):
    if (row.name, row.province_id) != (rule["name"], rule["province"]):
        raise ValueError(f"Catalog mismatch for {row.destination_id}")
    if rule["status"] not in {"approved", "pending_review"}:
        raise ValueError("Invalid review status")
    if rule["method"] == "island_polygon":
        prefix = "Đảo "
        valid = (
            row.destination_type == "island"
            and tags.get("place") == "island"
            and tags.get("type") == "multipolygon"
        )
    elif rule["method"] == "historic_admin":
        prefix = {"city": "Thành phố ", "town": "Thị xã "}[row.destination_type]
        valid = (
            tags.get("type") == "boundary"
            and tags.get("was:admin_level") == "6"
            and tags.get("was:boundary") == "administrative"
        )
        if rule["status"] == "approved":
            valid = (
                valid
                and tags.get("boundary") == "historic"
                and tags.get("end_date") == "2025-06-30"
            )
    else:
        raise ValueError("Unexpected boundary method")
    names = {tags.get(k, "").replace("–", "-") for k in ("name", "name:vi", "alt_name")}
    if not valid or prefix + row.name not in names:
        raise ValueError(f"OSM relation type or name mismatch for {row.name}")


def build_boundaries(pbf, version, provinces, destinations):
    rules = yaml.safe_load(RULES.read_text())
    local = rules["local_destinations"]
    hdx = province_shapes(provinces)
    tags, shapes = osm_shapes(pbf, local)
    mapped = set()
    rows = []
    for row in destinations:
        key = row.destination_id
        shape_id, province = hdx[row.province_id]
        if key in local:
            rule = local[key]
            rid = rule["relation"]
            check_local(row, rule, tags[rid])
            geom = shapes[rid]
            source = ("osm", f"relation/{rid}", rule["method"], version, rule["status"])
        else:
            if (
                row.destination_type not in {"province", "city"}
                or row.name != provinces[row.province_id]
                or row.province_id in mapped
            ):
                raise ValueError(f"Unreviewed destination: {row.name}")
            mapped.add(row.province_id)
            geom = province
            source = (
                "hdx",
                shape_id,
                "province_polygon",
                rules["hdx_version"],
                "approved",
            )
        if (
            geom.is_empty
            or not geom.is_valid
            or geom.geom_type not in {"Polygon", "MultiPolygon"}
            or not shapely.box(-180, -90, 180, 90).covers(geom)
        ):
            raise ValueError(f"Invalid WGS84 boundary for {row.name}")
        point = geom.representative_point()
        if not province.covers(point):
            raise ValueError(f"Boundary outside expected province: {row.name}")
        rows.append(
            (key, point.y, point.x, shapely.to_wkb(geom, byte_order=1), None, *source)
        )
    if mapped != provinces.keys() or len(rows) != len(mapped) + len(local):
        raise ValueError("Incomplete destination catalog")
    return rows
