"""Indexed point coverage against approved boundaries. Preserve all candidate keys."""

from math import asin, cos, radians, sin, sqrt

import shapely


def distance_km(lon, lat, scope):
    dy = radians(scope.latitude - lat)
    dx = radians(scope.longitude - lon)
    h = (
        sin(dy / 2) ** 2
        + cos(radians(lat)) * cos(radians(scope.latitude)) * sin(dx / 2) ** 2
    )
    return 12742.0176 * asin(sqrt(min(1.0, h)))


class GeographicIndex:
    def __init__(self, scopes, destinations):
        self.parents = {d.destination_id: d.province_id for d in destinations}
        if {s.destination_id for s in scopes} != self.parents.keys() or len(
            scopes
        ) != len(self.parents):
            raise ValueError("Refresh destination_boundary for this catalog first")
        self.polygons = []
        self.radii = []
        province_keys = set()
        shapes = []
        for scope in scopes:
            if scope.boundary_status != "approved":
                continue
            if scope.geometry is None:
                if (
                    scope.boundary_method != "radius"
                    or not scope.radius_km
                    or scope.radius_km <= 0
                    or scope.latitude is None
                    or scope.longitude is None
                ):
                    raise ValueError("Missing approved geometry or reviewed radius")
                self.radii.append(scope)
                continue
            geom = shapely.from_wkb(bytes(scope.geometry))
            if (
                not geom.is_valid
                or geom.is_empty
                or geom.geom_type not in ("Polygon", "MultiPolygon")
            ):
                raise ValueError(f"Invalid boundary {scope.destination_id}")
            if scope.boundary_method == "province_polygon":
                province_keys.add(self.parents[scope.destination_id])
            self.polygons.append(scope)
            shapes.append(geom)
        if len(province_keys) != 63:
            raise ValueError("Incomplete VN63 province index")
        shapely.prepare(shapes)
        self.tree = shapely.STRtree(shapes)

    def matches(self, place):
        x, y = place.longitude, place.latitude
        if x is None or y is None or not (-180 <= x <= 180 and -90 <= y <= 90):
            yield None, None, None, "missing_coordinates"
            return
        point = shapely.Point(x, y)
        covered = [
            self.polygons[i]
            for i in self.tree.query(point)
            if self.tree.geometries[i].covers(point)
        ]
        provinces = [s for s in covered if s.boundary_method == "province_polygon"]
        local = [s for s in covered if s.boundary_method != "province_polygon"]
        province = (
            self.parents[provinces[0].destination_id] if len(provinces) == 1 else None
        )
        for s in provinces:
            yield (
                s.destination_id,
                province,
                s.boundary_method,
                "assigned" if province else "province_conflict",
            )
        # The two levels are nested. Same-level overlaps have no approved precedence.
        compatible = [s for s in local if self.parents[s.destination_id] == province]
        for s in local:
            if self.parents[s.destination_id] != province:
                status = "province_conflict" if provinces else "ambiguous"
            else:
                status = "assigned" if len(compatible) == 1 else "ambiguous"
            yield s.destination_id, province, s.boundary_method, status
        estimates = [s for s in self.radii if distance_km(x, y, s) <= s.radius_km]
        for s in estimates:
            status = "estimated" if len(estimates) == 1 and not local else "ambiguous"
            if self.parents[s.destination_id] != province:
                status = "province_conflict" if provinces else "ambiguous"
            yield s.destination_id, province, "radius", status
        # An area crossing a boundary is only evidence for review, not membership.
        if not local and place.osm_type != "node" and place.geometry:
            geom = shapely.from_wkb(bytes(place.geometry))
            if geom.geom_type in ("Polygon", "MultiPolygon") and geom.is_valid:
                for i in self.tree.query(geom, predicate="overlaps"):
                    s = self.polygons[i]
                    if s.boundary_method != "province_polygon":
                        yield s.destination_id, province, "area_overlap", "ambiguous"
        if not province:
            yield None, None, None, "province_conflict" if provinces else "unassigned"
