"""Stream original OSM identities and full geometry into Bronze v2 batches."""

import base64
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import osmium
from shapely import from_wkb, to_wkb
from shapely.errors import GEOSException
from shapely.geometry import Point

from .adapters import BronzeRow, canonical_json, payload_hash
from .osm import classify


def bronze_batches(path, raw, rules, identity, work, counters, batch_size):
    if batch_size < 1:
        raise ValueError("Batch size must be positive")
    counters.update(
        {
            "nodes_read": 0,
            "ways_read": 0,
            "relations_read": 0,
            "excluded_objects": 0,
            "unsupported_relations": 0,
            "matched_objects": 0,
            "output_rows": 0,
            "geometry_errors": 0,
            "geometry_error_examples": [],
        }
    )
    factory = osmium.geom.WKBFactory()
    cache = Path(work) / f"node-cache-{uuid4().hex}.bin"
    pending = {}
    emitted = set()
    batch = []

    def original(obj, osm_type, tags):
        updated = obj.timestamp
        return {
            "osm_id": obj.id,
            "osm_type": osm_type,
            "tags": tags,
            "osm_updated_at": updated.isoformat()
            if (isinstance(updated, datetime) and updated.year > 1970)
            else None,
            "collected_at": raw["collected_at"],
        }

    def record(attributes, geometry=None, error=None):
        key = (attributes["osm_type"], attributes["osm_id"])
        if key in emitted:
            raise ValueError(f"Duplicate original OSM identity: {key}")
        emitted.add(key)
        geometry_type = geometry.geom_type if geometry is not None else None
        latitude, longitude, binary = None, None, None
        try:
            if error:
                raise ValueError(error)
            if geometry is None or geometry.is_empty or not geometry.is_valid:
                raise ValueError("empty_or_invalid_geometry")
            if geometry_type not in {"Point", "Polygon", "MultiPolygon", "LineString"}:
                raise ValueError("unsupported_geometry_type")
            x0, y0, x1, y1 = geometry.bounds
            if not (-180 <= x0 <= x1 <= 180 and -90 <= y0 <= y1 <= 90):
                raise ValueError("coordinates_outside_wgs84")
            point = (
                geometry
                if geometry_type == "Point"
                else geometry.representative_point()
            )
            longitude, latitude = point.x, point.y
            binary = base64.b64encode(to_wkb(geometry, byte_order=1)).decode("ascii")
        except ValueError as exc:
            counters["geometry_errors"] += 1
            if len(counters["geometry_error_examples"]) < 20:
                counters["geometry_error_examples"].append(
                    {
                        "osm_type": key[0],
                        "osm_id": key[1],
                        "reason": str(exc),
                    }
                )
        payload = {
            **attributes,
            "latitude": latitude,
            "longitude": longitude,
            "geometry": binary,
            "geometry_type": geometry_type,
        }
        index = counters["output_rows"]
        counters["output_rows"] += 1
        return BronzeRow(
            source_row_index=index,
            source_id="osm",
            record_type="place",
            source_record_id=f"{key[0]}/{key[1]}",
            source_uri=f"https://www.openstreetmap.org/{key[0]}/{key[1]}",
            batch_id=f"b_osm_{identity}",
            ingested_at=raw["collected_at"],
            source_collected_at_raw=raw["collected_at"],
            source_file=raw["raw_key"],
            payload_hash=payload_hash(payload),
            payload_json=canonical_json(payload),
        )

    try:
        # Areas for relations can arrive while their member ways are read,
        # before the original relation reaches the main stream.
        for relation in osmium.FileProcessor(str(path), osmium.osm.RELATION):
            tags = dict(relation.tags)
            if tags.get("type") == "multipolygon" and classify(tags, rules):
                pending[("relation", relation.id)] = original(
                    relation, "relation", tags
                )
        processor = (
            osmium.FileProcessor(str(path))
            .with_locations(
                f"sparse_file_array,{cache}",
            )
            .with_areas()
        )
        for obj in processor:
            if obj.is_area():
                key = ("way" if obj.from_way() else "relation", obj.orig_id())
                attributes = pending.pop(key, None)
                if attributes is None:
                    continue
                try:
                    if attributes["tags"].get("area") == "no":
                        geometry = from_wkb(attributes.pop("_line"))
                    else:
                        geometry = from_wkb(factory.create_multipolygon(obj))
                        if len(geometry.geoms) == 1:
                            geometry = geometry.geoms[0]
                    batch.append(record(attributes, geometry))
                except (RuntimeError, ValueError, GEOSException) as exc:
                    attributes.pop("_line", None)
                    batch.append(record(attributes, error=type(exc).__name__))
            else:
                osm_type = (
                    "node" if obj.is_node() else "way" if obj.is_way() else "relation"
                )
                counters[
                    {
                        "node": "nodes_read",
                        "way": "ways_read",
                        "relation": "relations_read",
                    }[osm_type]
                ] += 1
                tags = dict(obj.tags)
                if classify(tags, rules) is None:
                    counters["excluded_objects"] += 1
                    continue
                counters["matched_objects"] += 1
                attributes = original(obj, osm_type, tags)
                if osm_type == "relation":
                    if tags.get("type") == "multipolygon":
                        if (osm_type, obj.id) not in emitted:
                            pending.setdefault((osm_type, obj.id), attributes)
                    else:
                        counters["unsupported_relations"] += 1
                    continue
                try:
                    if osm_type == "node":
                        geometry = Point(obj.location.lon, obj.location.lat)
                    elif obj.is_closed() and len(obj.nodes) >= 4:
                        if tags.get("area") == "no":
                            attributes["_line"] = factory.create_linestring(obj)
                        pending[(osm_type, obj.id)] = attributes
                        continue
                    else:
                        geometry = from_wkb(factory.create_linestring(obj))
                    batch.append(record(attributes, geometry))
                except (RuntimeError, ValueError, GEOSException) as exc:
                    attributes.pop("_line", None)
                    batch.append(record(attributes, error=type(exc).__name__))
            if len(batch) >= batch_size:
                yield tuple(batch)
                batch.clear()
        for attributes in pending.values():
            line = attributes.pop("_line", None)
            batch.append(
                record(
                    attributes,
                    from_wkb(line) if line else None,
                    error=None if line else "area_assembly_failed",
                )
            )
            if len(batch) >= batch_size:
                yield tuple(batch)
                batch.clear()
        if batch:
            yield tuple(batch)
        if (
            counters["output_rows"]
            != counters["matched_objects"] - counters["unsupported_relations"]
        ):
            raise ValueError("OSM extraction count reconciliation failed")
    finally:
        cache.unlink(missing_ok=True)
